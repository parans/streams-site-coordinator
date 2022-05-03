package com.teradata.streams.sitecoordinator.services.impl;

import java.text.MessageFormat;
import java.util.HashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutorService;

import com.fasterxml.jackson.databind.JsonNode;
import com.teradata.streams.sitecoordinator.configurations.AwsWorkerOrchestratorConfiguration;
import com.teradata.streams.sitecoordinator.exceptions.StreamIdempotencyException;
import com.teradata.streams.sitecoordinator.services.utils.IdGenerator;
import com.teradata.streams.sitecoordinator.util.AWSUtil;
import org.apache.http.HttpStatus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;

import software.amazon.awssdk.regions.internal.util.EC2MetadataUtils;
import software.amazon.awssdk.services.ecs.EcsClient;
import software.amazon.awssdk.services.ecs.model.CapacityProviderStrategyItem;
import software.amazon.awssdk.services.ecs.model.ClientException;
import software.amazon.awssdk.services.ecs.model.ContainerDefinition;
import software.amazon.awssdk.services.ecs.model.CreateServiceRequest;
import software.amazon.awssdk.services.ecs.model.CreateServiceResponse;
import software.amazon.awssdk.services.ecs.model.DeleteServiceRequest;
import software.amazon.awssdk.services.ecs.model.DeleteServiceResponse;
import software.amazon.awssdk.services.ecs.model.DeregisterTaskDefinitionRequest;
import software.amazon.awssdk.services.ecs.model.DeregisterTaskDefinitionResponse;
import software.amazon.awssdk.services.ecs.model.DesiredStatus;
import software.amazon.awssdk.services.ecs.model.HostVolumeProperties;
import software.amazon.awssdk.services.ecs.model.InvalidParameterException;
import software.amazon.awssdk.services.ecs.model.KeyValuePair;
import software.amazon.awssdk.services.ecs.model.ListServicesRequest;
import software.amazon.awssdk.services.ecs.model.ListServicesResponse;
import software.amazon.awssdk.services.ecs.model.ListTagsForResourceRequest;
import software.amazon.awssdk.services.ecs.model.ListTagsForResourceResponse;
import software.amazon.awssdk.services.ecs.model.ListTasksRequest;
import software.amazon.awssdk.services.ecs.model.ListTasksResponse;
import software.amazon.awssdk.services.ecs.model.LogConfiguration;
import software.amazon.awssdk.services.ecs.model.MountPoint;
import software.amazon.awssdk.services.ecs.model.PlacementStrategy;
import software.amazon.awssdk.services.ecs.model.PlacementStrategyType;
import software.amazon.awssdk.services.ecs.model.RegisterTaskDefinitionRequest;
import software.amazon.awssdk.services.ecs.model.RegisterTaskDefinitionResponse;
import software.amazon.awssdk.services.ecs.model.ServerException;
import software.amazon.awssdk.services.ecs.model.Service;
import software.amazon.awssdk.services.ecs.model.ServiceNotActiveException;
import software.amazon.awssdk.services.ecs.model.ServiceNotFoundException;
import software.amazon.awssdk.services.ecs.model.StopTaskRequest;
import software.amazon.awssdk.services.ecs.model.StopTaskResponse;
import software.amazon.awssdk.services.ecs.model.Tag;
import software.amazon.awssdk.services.ecs.model.TaskDefinition;
import software.amazon.awssdk.services.ecs.model.UpdateServiceRequest;
import software.amazon.awssdk.services.ecs.model.UpdateServiceResponse;
import software.amazon.awssdk.services.ecs.model.Volume;
import com.teradata.streams.sitecoordinator.exceptions.WorkerOrchestratorException;
import com.teradata.streams.sitecoordinator.exceptions.WorkerTimedWaitException;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamStatus;
import com.teradata.streams.sitecoordinator.services.WorkerOrchestratorService;
import org.springframework.cache.annotation.Cacheable;

import static com.teradata.streams.sitecoordinator.util.AWSUtil.getPropertiesFromSecretsManager;


/**
 * DefaultWorkerOrchestratorService is the AWS ECS orchestrator
 * @author sp186129
 *
 */
public class AwsWorkerOrchestratorService implements WorkerOrchestratorService {
    private static final Logger logger = LoggerFactory.getLogger(AwsWorkerOrchestratorService.class);

    @Autowired
    private AwsWorkerOrchestratorConfiguration awsWorkerOrchestratorConfiguration;

    @Autowired
    private ExecutorService awsWorkerOrchestratorFixedThreadPool;

    private static final String IDEMPOTENCY_ERROR = "idempotent";

    public static final String IW_TASK = "ingest-worker";

    public static final String WORKER_PREFIX = "streams-worker";
    
    private static final String SITE_COORDINATOR_URL_ENV = "SITE_COORDINATOR_URL"; 
    
    public static final String STREAM_ID_ENV = "STREAM_ID";
    
    public static final String WORKER_ID_ENV = "WORKER_ID";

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

    private static final Tag INGEST_WORKER_TAG = Tag.builder().key(TYPE).value(IW_TASK).build();
    
    private static final String ETC_TDQG = "etc-tdqg";
    private static final String OPT_TDQG = "opt-tdqg";
    private static final String VAR_TDQG = "var-tdqg";
    private static final String SHARED_MEMORY = "shared-memory";
    
    private final EcsClient ecs;
    
    // Maps a stream id to the ECS service name
    private final Map<String, String> serviceNameByStreamId = new HashMap<>();
    private final IdGenerator idGenerator;

    public AwsWorkerOrchestratorService(EcsClient ecs, IdGenerator idGenerator) {
        this.ecs = ecs;
        this.idGenerator = idGenerator;
    }
    
    @Cacheable(value = "ingestWorkerTag")
    private String ingestWorkerImageName() {
        return awsWorkerOrchestratorConfiguration.getIngestWorkerImageName().concat(":")
                .concat(ingestWorkerTag());
    }

    private String ingestWorkerTag() {
        JsonNode ssoSecretsJson = getPropertiesFromSecretsManager(awsWorkerOrchestratorConfiguration.getRegion(),
                awsWorkerOrchestratorConfiguration.getSecretKey());
        return ssoSecretsJson.get("ingest-worker.tag").asText();
    }

    private LinkedList<Tag> createWorkerTags(String streamId) {

        var workerTags =  new LinkedList<Tag> ();
        workerTags.push(Tag.builder().key(TYPE).value(IW_TASK).build());
        workerTags.push(Tag.builder().key(STREAM_ID_ENV).value(streamId).build());
        return workerTags;
    }
    
    private ContainerDefinition createIngestWorkerContainerDefinition(Stream stream) {
        
        var kValuePairs = new LinkedList<KeyValuePair>();
        var kvPair = KeyValuePair.builder()
                        .name(SITE_COORDINATOR_URL_ENV)
                        .value(awsWorkerOrchestratorConfiguration.getSiteUrl()).build();
        kValuePairs.add(kvPair);

        kvPair = KeyValuePair.builder()
                    .name(SITE_COORDINATOR_REGION_ENV)
                    .value(awsWorkerOrchestratorConfiguration.getRegion()).build();
        kValuePairs.add(kvPair);

        kvPair = KeyValuePair.builder()
                    .name(STREAM_ID_ENV)
                    .value(stream.getId()).build();
        kValuePairs.add(kvPair);

        kvPair = KeyValuePair.builder()
                    .name(WORKER_SYNC_PERIOD_ENV)
                    .value(Long.toString(awsWorkerOrchestratorConfiguration.getWorkerSyncPeriod())).build();
        kValuePairs.add(kvPair);

        kvPair = KeyValuePair.builder()
                    .name(WORKER_BYTE_BUFFER_QUEUE_SIZE_ENV)
                    .value(Integer.toString(awsWorkerOrchestratorConfiguration.getWorkerByteBufferQueueSize())).build();
        kValuePairs.add(kvPair);

        kvPair = KeyValuePair.builder()
                    .name(WORKER_FETCH_CONFIG_RETRIES_ENV)
                    .value(Integer.toString(awsWorkerOrchestratorConfiguration.getWorkerFetchConfigRetries())).build();
        kValuePairs.add(kvPair);

        kvPair = KeyValuePair.builder()
                    .name(WORKER_FETCH_CONFIG_SYNC_INTERVAL_ENV)
                    .value(Long.toString(awsWorkerOrchestratorConfiguration.getWorkerFetchConfigSyncInterval())).build();
        kValuePairs.add(kvPair);

        kvPair = KeyValuePair.builder()
                    .name(WORKER_BUFFER_SIZING_FACTOR_ENV)
                    .value(Integer.toString(awsWorkerOrchestratorConfiguration.getWorkerBufferSizingFactor())).build();
        kValuePairs.add(kvPair);

        kvPair = KeyValuePair.builder()
                    .name(WORKER_DATADOG_ENABLED)
                    .value(Boolean.toString(awsWorkerOrchestratorConfiguration.isWorkerDatadogEnabled())).build();
        kValuePairs.add(kvPair);

        kvPair = KeyValuePair.builder()
                    .name(WORKER_DATADOG_HOST)
                    .value(awsWorkerOrchestratorConfiguration.getWorkerDatadogHost()).build();
        kValuePairs.add(kvPair);
        
        kvPair = KeyValuePair.builder()
                    .name(WORKER_DATADOG_POLLING_FREQUENCY_MS)
                    .value(Integer.toString(awsWorkerOrchestratorConfiguration.getWorkerDatadogPollingFrequencyMs()))
                    .build();
        kValuePairs.add(kvPair);
        
        kvPair = KeyValuePair.builder()
                    .name(WORKER_DATADOG_STEP_MS)
                    .value(Integer.toString(awsWorkerOrchestratorConfiguration.getWorkerDatadogStepMs())).build();
        kValuePairs.add(kvPair);
        
        kvPair = KeyValuePair.builder()
                .name(WORKER_DATADOG_TAG_PROVIDER)
                .value(awsWorkerOrchestratorConfiguration.getProvider()).build();
        kValuePairs.add(kvPair);
        
        kvPair = KeyValuePair.builder()
                .name(WORKER_DATADOG_TAG_ENV)
                .value(awsWorkerOrchestratorConfiguration.getEnvironment()).build();
        kValuePairs.add(kvPair);
        
        kvPair = KeyValuePair.builder()
                .name(WORKER_DATADOG_TAG_SITE_ID)
                .value(awsWorkerOrchestratorConfiguration.getSiteId()).build();
        kValuePairs.add(kvPair);

        kvPair = KeyValuePair.builder()
                    .name(WORKER_JAVA_OPTIONS)
                    .value(awsWorkerOrchestratorConfiguration.getIngestWorkerJavaFlags()).build();
        kValuePairs.add(kvPair);

        kvPair = KeyValuePair.builder()
                    .name(STREAMS_CUSTOMER_ID)
                    .value(awsWorkerOrchestratorConfiguration.getStreamsCustomerId()).build();
        kValuePairs.add(kvPair);

        List<MountPoint> mountPoints = new LinkedList<>();
        
        MountPoint mp = MountPoint.builder()
                            .containerPath(awsWorkerOrchestratorConfiguration.getVolumeMap().get(ETC_TDQG))
                            .sourceVolume(ETC_TDQG)
                            .readOnly(false).build();
        mountPoints.add(mp);
        
        mp = MountPoint.builder()
                .containerPath(awsWorkerOrchestratorConfiguration.getVolumeMap().get(OPT_TDQG))
                .sourceVolume(OPT_TDQG)
                .readOnly(false).build();
        mountPoints.add(mp);
        
        mp = MountPoint.builder()
                .containerPath(awsWorkerOrchestratorConfiguration.getVolumeMap().get(VAR_TDQG))
                .sourceVolume(VAR_TDQG)
                .readOnly(false).build();
        mountPoints.add(mp);
        
        mp = MountPoint.builder()
                .containerPath(awsWorkerOrchestratorConfiguration.getVolumeMap().get(SHARED_MEMORY))
                .sourceVolume(SHARED_MEMORY)
                .readOnly(false).build();
        mountPoints.add(mp);
        
        String awsLogGroup = "/ecs/" + awsWorkerOrchestratorConfiguration.getEcsCluster() + "/worker";
        logger.debug("region of container logs is {}", awsWorkerOrchestratorConfiguration.getRegion());
        logger.debug("the awsLogGroup is {}", awsLogGroup);
        var logOptions = new HashMap<String, String>();
        logOptions.put("awslogs-group", awsLogGroup);
        logOptions.put("awslogs-region", awsWorkerOrchestratorConfiguration.getRegion());
        logOptions.put("awslogs-stream-prefix", stream.getId());

        var logConfiguration = LogConfiguration.builder()
                                                .logDriver("awslogs")
                                                .options(logOptions).build();
        
        //Minimal Container definition is name, image and environment
        return ContainerDefinition.builder()
                .image(ingestWorkerImageName())
                .memory(Integer.valueOf(awsWorkerOrchestratorConfiguration.getMemory()))
                .environment(kValuePairs)
                .name(awsWorkerOrchestratorConfiguration.getIngestWorkerContainerName())
                .mountPoints(mountPoints)
                .logConfiguration(logConfiguration)
                .build();
    }
    
    private String taskDefinitionName(String streamId) {
        return serviceName(streamId);
    }

    private String serviceName(String streamId) {
        serviceNameByStreamId.putIfAbsent(streamId, 
                WORKER_PREFIX.concat("-").concat(streamId).concat("--").concat(idGenerator.generate()));
        return serviceNameByStreamId.get(streamId);
    }

    
    private TaskDefinition createIngestWorkerTaskDefinition(Stream stream,
            ContainerDefinition ingestWorkerContainerDefinition) throws WorkerOrchestratorException {
        
        String streamId = stream.getId();
        List<Volume> volumes = new LinkedList<>();

        Volume v = Volume.builder().name(ETC_TDQG)
                .host(HostVolumeProperties.builder()
                        .sourcePath(awsWorkerOrchestratorConfiguration.getVolumeMap().get(ETC_TDQG))
                        .build())
                .build();
        volumes.add(v);

        v = Volume.builder().name(OPT_TDQG)
                .host(HostVolumeProperties.builder()
                        .sourcePath(awsWorkerOrchestratorConfiguration.getVolumeMap().get(OPT_TDQG))
                        .build())
                .build();
        volumes.add(v);

        v = Volume.builder().name(VAR_TDQG)
                .host(HostVolumeProperties.builder()
                        .sourcePath(awsWorkerOrchestratorConfiguration.getVolumeMap().get(VAR_TDQG))
                        .build())
                .build();
        volumes.add(v);
        
        v = Volume.builder().name(SHARED_MEMORY)
                .host(HostVolumeProperties.builder()
                        .sourcePath(awsWorkerOrchestratorConfiguration.getVolumeMap().get(SHARED_MEMORY))
                        .build())
                .build();
        volumes.add(v);
        
        RegisterTaskDefinitionRequest taskDefinitionRequest = RegisterTaskDefinitionRequest.builder()
                .containerDefinitions(ingestWorkerContainerDefinition)
                .cpu(awsWorkerOrchestratorConfiguration.getCpus())
                .memory(awsWorkerOrchestratorConfiguration.getMemory())
                .executionRoleArn(awsWorkerOrchestratorConfiguration.getExecutionRoleArn())
                .taskRoleArn(awsWorkerOrchestratorConfiguration.getTaskRoleArn())
                .family(taskDefinitionName(streamId))
                .volumes(volumes)
                .build();

        RegisterTaskDefinitionResponse result;
        try {
            result = ecs.registerTaskDefinition(taskDefinitionRequest);
            int statusCode = result.sdkHttpResponse().statusCode();
            if (statusCode != HttpStatus.SC_OK) {
                logger.error("Task definition register failed, streamId: {}, statusCode: {}, response: {}",
                        streamId, statusCode, result.sdkHttpResponse());
                throw new WorkerOrchestratorException("Task definition register failed, status code: "
                        + statusCode);
            }
        } catch (ServerException | ClientException | InvalidParameterException e) {
            String message = String.format("Task definition register failed, streamId: %s, error: %s",
                    streamId, e.getMessage());
            logger.error(message);
            throw new WorkerOrchestratorException(message);
        }
        return result.taskDefinition();
    }
    
    private Service spawnIngestWorkerTasks(Stream stream,
            TaskDefinition taskDefinition) throws WorkerOrchestratorException, StreamIdempotencyException {

        String ecsClusterName = awsWorkerOrchestratorConfiguration.getEcsCluster();
        String streamId = stream.getId();
        String capacityProviderName = AWSUtil.getCapacityProviderName(ecsClusterName);
        CapacityProviderStrategyItem capacityProviderStrategyItem = CapacityProviderStrategyItem.builder()
                .capacityProvider(capacityProviderName)
                .base(awsWorkerOrchestratorConfiguration.getCapacityProviderBase())
                .weight(awsWorkerOrchestratorConfiguration.getCapacityProviderWeight())
                .build();

        PlacementStrategy placementStrategy = PlacementStrategy.builder()
                .type(PlacementStrategyType.BINPACK)
                .field("cpu")
                .build();

        CreateServiceRequest csr = CreateServiceRequest.builder()
                .serviceName(serviceName(streamId))
                .cluster(ecsClusterName)
                .desiredCount(stream.getStreamAllocationPlan().numberOfWorkers())
                .taskDefinition(taskDefinition.family())
                .capacityProviderStrategy(capacityProviderStrategyItem)
                .placementStrategy(placementStrategy)
                .tags(createWorkerTags(streamId))
                .build();

        Service ecsService;
        try {
            logger.info("Trying to create service {}", csr.serviceName());
            CreateServiceResponse result = ecs.createService(csr);
            int statusCode = result.sdkHttpResponse().statusCode();
            if (statusCode != HttpStatus.SC_OK) {
                logger.error("Service could not be created, streamId: {}, statusCode: {}, response: {}",
                        streamId, statusCode, result.sdkHttpResponse());
                throw new WorkerOrchestratorException(
                        "Service could not be created, statusCode: " + statusCode);
            }
            logger.debug("Created ECS service, service/streamId: {}", streamId);
            ecsService = result.service();
        } catch (InvalidParameterException e) {
            String message = String.format("Service creation failed, streamId: %s, error: %s", streamId, e.getMessage());
            logger.error(message);
            if(e.getMessage().trim().contains(IDEMPOTENCY_ERROR)) {
                throw new StreamIdempotencyException(message);
            }
            throw new WorkerOrchestratorException(message);
        } catch (ServerException | ClientException e) {
            String message = String.format("Service creation failed, streamId: %s, error: %s", streamId, e.getMessage());
            logger.error(message);
            throw new WorkerOrchestratorException(message);
        }

        return ecsService;
    }
    
    private ListTasksResponse waitForDesiredState(Stream stream, DesiredStatus desiredStatus, int desiredCount) throws WorkerTimedWaitException {

        return waitForDesiredState(stream.getId(), desiredStatus, desiredCount);
    }

    private ListTasksResponse waitForDesiredState(String streamId, DesiredStatus desiredStatus, int desiredCount) throws WorkerTimedWaitException {
        // ECS does its best to calculate the final number of instances that need to be spun up based on the number of
        // tasks in the queue. Based on that, we can keep the delay constant to 10 minutes with 5 sec polling.
        // Typically, workers that find free capacity on a EC2 should come up quickly.
        // Workers that need a new EC2 instance will take a couple of minutes for the EC2 to come up first and then provision itself.

        // (120*5)sec / 60 = 10 minutes
        int retries = 120;
        ListTasksRequest listTasksRequest = ListTasksRequest.builder()
                .cluster(awsWorkerOrchestratorConfiguration.getEcsCluster())
                .serviceName(serviceName(streamId))
                .desiredStatus(desiredStatus)
                .build();
        ListTasksResponse result;
        while (true) {
            try {
                result = ecs.listTasks(listTasksRequest);
                int statusCode = result.sdkHttpResponse().statusCode();
                if (statusCode != HttpStatus.SC_OK) {
                    String message = String.format("Could not list tasks, streamId: %s, statusCode: %s, response: %s",
                            streamId, statusCode, result.sdkHttpResponse());
                    logger.error(message);
                    throw new WorkerTimedWaitException(message);
                }
                if (result.taskArns().size() == desiredCount)
                    break;
            } catch (ServiceNotFoundException e) {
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
        return result;
    }
    
    @Override
    public void spawnWorkers(Stream stream) throws WorkerOrchestratorException, WorkerTimedWaitException, StreamIdempotencyException {
        /**
         * At the end of orchestrate step update the status of the task in the control
         * plane to CREATED
         */
        //create a ingest worker container definition
        ContainerDefinition ingestWorkerContainerDefinition = createIngestWorkerContainerDefinition(stream);
        
        //create a task definition in ecs
        TaskDefinition taskDefinition = createIngestWorkerTaskDefinition(stream, ingestWorkerContainerDefinition);
        
        //create an ECS service which spawns off ingest worker ECS tasks 
        Service service = spawnIngestWorkerTasks(stream, taskDefinition);
        
        logger.info("Running count: {}, streamId: {}", service.runningCount(), stream.getId());
        
        //wait till the desired state is reached
        waitForDesiredState(stream, DesiredStatus.RUNNING, service.desiredCount());

        stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.CREATED);
    }

    @Override
    public void destroyWorkers(Stream stream) throws WorkerOrchestratorException { 
        destroyWorkers(stream.getId());
        if(stream.getStreamStatus().getCurrentState().get() != StreamStatus.STATE.ERROR) {
            stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.DELETED);
        }
    }

    public void destroyWorkers(String streamId) throws WorkerOrchestratorException {

        UpdateServiceRequest req = UpdateServiceRequest.builder()
                                        .cluster(awsWorkerOrchestratorConfiguration.getEcsCluster())
                                        .desiredCount(0)
                                        .service(serviceName(streamId))
                                        .build();

        UpdateServiceResponse updateResult;
        try {
            updateResult = ecs.updateService(req);
            int statusCode = updateResult.sdkHttpResponse().statusCode();
            if (statusCode != HttpStatus.SC_OK) {
                logger.error("Service could not be updated, streamId: {}, statusCode: {}, result: {}", streamId,
                        statusCode, updateResult.sdkHttpResponse());
                throw new WorkerOrchestratorException(
                        "Service could not be deleted, code:" + statusCode);
            }
            logger.debug("Service updated, streamId: {}", streamId);
        } catch (ServerException | ClientException e) {
            logger.error("Service could not be updated, streamId: {}, error: {}", streamId, e);
            throw new WorkerOrchestratorException("Service could not be updated");
        } catch (ServiceNotActiveException ex) {
            // Just log and continue, the task/service deletion should still be attempted
            logger.warn("Failed to update the ecs service since it is not active. Continuing with the " +
                    "cleanup anyway. streamId: {}, error: {}", streamId, ex);
        } catch (ServiceNotFoundException ex) {
            // Stop here, we can't delete the service at this point or retrieve the task definition
            logger.warn("Failed to update the ecs service since it was not found. Stopping ecs cleanup. " +
                    "streamId: {}, error: {}", streamId, ex);
            return;
        }
        
        // since the number of services has been updated and also the workers have stopped we can delete the task service
        DeleteServiceRequest deleteServiceRequest = DeleteServiceRequest.builder()
                                                        .service(serviceName(streamId))
                                                        .cluster(awsWorkerOrchestratorConfiguration.getEcsCluster())
                                                        .force(true)
                                                        .build();

        DeleteServiceResponse deleteResult;
        try {
            deleteResult = ecs.deleteService(deleteServiceRequest);
            int statusCode = deleteResult.sdkHttpResponse().statusCode();
            if (statusCode != HttpStatus.SC_OK) {
                logger.error("Service could not be deleted, streamId: {}, statusCode: {}, result: {}", streamId,
                        statusCode, deleteResult.sdkHttpResponse());
                throw new WorkerOrchestratorException(
                        "Service could not be deleted, code:" + statusCode);
            }
            serviceNameByStreamId.remove(streamId);
            logger.debug("Service deleted, streamId: {}", streamId);
        } catch (ServerException | ClientException e) {
            logger.error("Service could not be deleted ", e);
            throw new WorkerOrchestratorException("Service could not be deleted");
        } catch (ServiceNotFoundException ex) {
            // Log and return, the task definition isn't available in this case
            logger.warn("Failed to delete the ecs service since it doesn't exist. Stopping ecs cleanup. " +
                    "streamId: {}, error: {}", streamId, ex);
            return;
        }

        DeregisterTaskDefinitionRequest request = DeregisterTaskDefinitionRequest.builder()
                .taskDefinition(deleteResult.service().taskDefinition()).build();
        DeregisterTaskDefinitionResponse deregisterResult;
        try {
            deregisterResult = ecs.deregisterTaskDefinition(request);
            int statusCode = deleteResult.sdkHttpResponse().statusCode();
            if (statusCode != HttpStatus.SC_OK) {
                logger.error("Could not deregister task definition, streamId: {}, statusCode: {}, result: {}",
                        streamId, statusCode, deregisterResult.sdkHttpResponse());
            } else {
                logger.debug("Task is de-registered, streamId: {}", streamId);
            }
        } catch (ServerException | ClientException | InvalidParameterException e) {
            //TODO: Capture this metric, if deletion does not happen then report it
            logger.error("Could not delete task definition", e);
        }
    }

    @Override
    public void deleteAllWorkers() throws WorkerOrchestratorException {
        logger.info("deleteAllWorkers() begin.");

        String lastToken = null;
        do {
            ListServicesResponse batchOfServices = getNextBatchOfServices(lastToken);
            if (batchOfServices == null) return;

            for(var serviceArn: batchOfServices.serviceArns()) {
                List<Tag> tags = getTags(serviceArn);

                if (!tags.contains(INGEST_WORKER_TAG)) {
                    // Continue if service is not worker
                    continue;
                }

                String streamId = getStreamIdAttachedToWorker(serviceArn, tags);

                // TODO: Q- should bootstrap fail if one of the workers could not be destroyed?
                awsWorkerOrchestratorFixedThreadPool.submit(() -> {
                    try {
                        destroyWorkers(streamId);
                        logger.info("deleteAllWorkers() Successfully destroyed worker for stream Id - {}.", streamId);

                    } catch (ServiceNotFoundException e) {
                        logger.error("FATAL_ERROR - Service not found when it should have been visible; stream - {}",
                                streamId, e);
                    } catch (WorkerOrchestratorException e) {
                        logger.error("FATAL_ERROR - An error occurred while destroying worker for the stream - {}",
                                streamId, e);
                    }
                });
            }

            lastToken = batchOfServices.nextToken();
        } while(lastToken != null);

        logger.info("deleteAllWorkers() end.");
    }

    @Override
    public void destroyWorkerInstance(String streamId, String workerSystemId) {
        logger.debug("destroyWorkerInstance() begin - streamId: {}, workerSystemId: {}", streamId, workerSystemId);
        int tryCount = 0;
        boolean success = false;
        while(tryCount < 3) {
            try {
                StopTaskRequest stopTaskRequest = StopTaskRequest.builder()
                                                        .cluster(awsWorkerOrchestratorConfiguration.getEcsCluster())
                                                        .task(workerSystemId)
                                                        .build();
                StopTaskResponse result = ecs.stopTask(stopTaskRequest);
                int statusCode = result.sdkHttpResponse().statusCode();
                if (statusCode != HttpStatus.SC_OK) {
                    logger.error("destroyWorkerInstance() Unable to stop worker task - streamId: {}, workerSystemId: {}, response: {}",
                        streamId, workerSystemId, result.sdkHttpResponse());
                    tryCount++;
                } else {
                    logger.info("destroyWorkerInstance() OK - streamId: {}, workerSystemId: {}, task: {}", streamId, workerSystemId,
                            result.task());
                    success = true;
                    break;
                }
            } catch (ServerException | ClientException | InvalidParameterException e) {
                logger.error("destroyWorkerInstance() failed - streamId: {}, workerSystemId: {}, error: {}", streamId, workerSystemId, e);
                tryCount++;
            }
        }
        if(!success) {
            logger.error("destroyWorkerInstance() Unable to stop worker task after 3 retries.streamId: {} workerSystemId: {}", streamId, workerSystemId);
        }
    }

    @Override
    public String getPrivateIpAddress() {
        return EC2MetadataUtils.getInstanceInfo().getPrivateIp();
    }

    private ListServicesResponse getNextBatchOfServices(String lastToken) throws WorkerOrchestratorException {
        ListServicesResponse result;
        try {
            var listServicesRequest = ListServicesRequest.builder()
                                                            .cluster(awsWorkerOrchestratorConfiguration.getEcsCluster())
                                                            .maxResults(100)
                                                            .nextToken(lastToken)
                                                            .build();
            result = ecs.listServices(listServicesRequest);
            int statusCode = result.sdkHttpResponse().statusCode();
            if (statusCode != HttpStatus.SC_OK) {
                logger.error("Not able to get the list of services, statusCode: {}, result: {}", statusCode,
                        result.sdkHttpResponse());
                throw new WorkerOrchestratorException("Unable to delete workers because list service failed: " + statusCode);
            }
        } catch (ServerException | ClientException | InvalidParameterException e) {
            throw new WorkerOrchestratorException(e.getMessage(), e);
        } catch (ServiceNotFoundException e) {
            logger.warn("No Worker services running so skipping deleting workers");
            // since there are no workers running, so we dont need to do anything.
            return null;
        }
        return result;
    }

    private String getStreamIdAttachedToWorker(String serviceArn, List<Tag> tags) throws WorkerOrchestratorException {
        Optional<Tag> streamIdTag = tags.stream()
                .filter((Tag tag) -> tag.key()
                        .equals(STREAM_ID_ENV)).findFirst();
        if (streamIdTag.isEmpty()) {
            String errorMessage = MessageFormat.format("Unable to delete workers. Reason: Could not " +
                    "find {0} tag in worker service - {1}", STREAM_ID_ENV, serviceArn);
            logger.error(errorMessage);

            throw new WorkerOrchestratorException(errorMessage);
        }
        serviceNameByStreamId.putIfAbsent(streamIdTag.get().value(), serviceArn);
        return streamIdTag.get().value();
    }

    private List<Tag> getTags(String serviceArn) throws WorkerOrchestratorException {
        try{
            ListTagsForResourceRequest listTagsForResourceRequest = ListTagsForResourceRequest.builder()
                                                                        .resourceArn(serviceArn)
                                                                        .build();
            ListTagsForResourceResponse listTagsForResourceResult = ecs.listTagsForResource(listTagsForResourceRequest);
            int statusCode = listTagsForResourceResult.sdkHttpResponse().statusCode();
            if (statusCode != HttpStatus.SC_OK) {
                logger.error("Not able to get the list of services, statusCode: {}, result: {}", statusCode,
                        listTagsForResourceResult.sdkHttpResponse());
                throw new WorkerOrchestratorException("Unable to delete workers because list service failed: " + statusCode);
            }

            return listTagsForResourceResult.tags();

        } catch (ServerException | ClientException | InvalidParameterException e) {
            throw new WorkerOrchestratorException(e.getMessage(), e);
        }
    }

    @Override
    public void updateWorkers(Stream stream, int targetCount) throws WorkerOrchestratorException, WorkerTimedWaitException, StreamIdempotencyException {
        logger.debug("updateWorkers(): streamId: {}, targetCount: {}", stream.getId(), targetCount);
        String streamId = stream.getId();
        UpdateServiceRequest req = UpdateServiceRequest.builder()
                .cluster(awsWorkerOrchestratorConfiguration.getEcsCluster())
                .desiredCount(targetCount)
                .service(serviceName(streamId))
                .build();

        try {
            UpdateServiceResponse updateResult = ecs.updateService(req);
            int statusCode = updateResult.sdkHttpResponse().statusCode();
            if (statusCode != HttpStatus.SC_OK) {
                logger.error("Service could not be updated, streamId: {}, statusCode: {}, result: {}", streamId,
                        statusCode, updateResult.sdkHttpResponse());
                throw new WorkerOrchestratorException("Service could not be updated, code:" + statusCode);
            }
            logger.debug("Service updated, streamId: {}, {}", streamId, targetCount);
        } catch (ServerException | ClientException | ServiceNotActiveException | ServiceNotFoundException e) {
            logger.error("Service could not be updated, streamId: {}, error: {}", streamId, e);
            throw new WorkerOrchestratorException("Service could not be updated");
        }
    }
}
