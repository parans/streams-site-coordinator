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

import com.amazonaws.services.ecs.AmazonECS;
import com.amazonaws.services.ecs.model.CapacityProviderStrategyItem;
import com.amazonaws.services.ecs.model.ClientException;
import com.amazonaws.services.ecs.model.ContainerDefinition;
import com.amazonaws.services.ecs.model.CreateServiceRequest;
import com.amazonaws.services.ecs.model.CreateServiceResult;
import com.amazonaws.services.ecs.model.DeleteServiceRequest;
import com.amazonaws.services.ecs.model.DeleteServiceResult;
import com.amazonaws.services.ecs.model.DeregisterTaskDefinitionRequest;
import com.amazonaws.services.ecs.model.DeregisterTaskDefinitionResult;
import com.amazonaws.services.ecs.model.DesiredStatus;
import com.amazonaws.services.ecs.model.HostVolumeProperties;
import com.amazonaws.services.ecs.model.InvalidParameterException;
import com.amazonaws.services.ecs.model.KeyValuePair;
import com.amazonaws.services.ecs.model.ListServicesRequest;
import com.amazonaws.services.ecs.model.ListServicesResult;
import com.amazonaws.services.ecs.model.ListTagsForResourceRequest;
import com.amazonaws.services.ecs.model.ListTagsForResourceResult;
import com.amazonaws.services.ecs.model.ListTasksRequest;
import com.amazonaws.services.ecs.model.ListTasksResult;
import com.amazonaws.services.ecs.model.LogConfiguration;
import com.amazonaws.services.ecs.model.MountPoint;
import com.amazonaws.services.ecs.model.PlacementStrategy;
import com.amazonaws.services.ecs.model.PlacementStrategyType;
import com.amazonaws.services.ecs.model.RegisterTaskDefinitionRequest;
import com.amazonaws.services.ecs.model.RegisterTaskDefinitionResult;
import com.amazonaws.services.ecs.model.ServerException;
import com.amazonaws.services.ecs.model.Service;
import com.amazonaws.services.ecs.model.ServiceNotActiveException;
import com.amazonaws.services.ecs.model.ServiceNotFoundException;
import com.amazonaws.services.ecs.model.StopTaskRequest;
import com.amazonaws.services.ecs.model.StopTaskResult;
import com.amazonaws.services.ecs.model.Tag;
import com.amazonaws.services.ecs.model.TaskDefinition;
import com.amazonaws.services.ecs.model.UpdateServiceRequest;
import com.amazonaws.services.ecs.model.UpdateServiceResult;
import com.amazonaws.services.ecs.model.Volume;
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

    public static final String TYPE = "type";

    public static final String WORKER_JAVA_OPTIONS = "JDK_JAVA_OPTIONS";

    public static final String STREAMS_CUSTOMER_ID = "STREAMS_CUSTOMER-ID";

    public static final String SITE_COORDINATOR_REGION_ENV="SITE_COORDINATOR_REGION";

    private static final Tag INGEST_WORKER_TAG = new Tag().withKey(TYPE).withValue(IW_TASK);
    
    private static final String ETC_TDQG = "etc-tdqg";
    private static final String OPT_TDQG = "opt-tdqg";
    private static final String VAR_TDQG = "var-tdqg";
    private static final String SHARED_MEMORY = "shared-memory";
    
    private final AmazonECS ecs;
    
    // Maps a stream id to the ECS service name
    private final Map<String, String> serviceNameByStreamId = new HashMap<>();
    private final IdGenerator idGenerator;

    public AwsWorkerOrchestratorService(AmazonECS ecs, IdGenerator idGenerator) {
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
        workerTags.push(new Tag().withKey(TYPE).withValue(IW_TASK));
        workerTags.push(new Tag().withKey(STREAM_ID_ENV).withValue(streamId));
        return workerTags;
    }
    
    private ContainerDefinition createIngestWorkerContainerDefinition(Stream stream) {
        
        var kValuePairs = new LinkedList<KeyValuePair>();
        var kvPair = new KeyValuePair()
                        .withName(SITE_COORDINATOR_URL_ENV)
                        .withValue(awsWorkerOrchestratorConfiguration.getSiteUrl());
        kValuePairs.add(kvPair);

        kvPair = new KeyValuePair()
                .withName(SITE_COORDINATOR_REGION_ENV)
                .withValue(awsWorkerOrchestratorConfiguration.getRegion());
        kValuePairs.add(kvPair);

        kvPair = new KeyValuePair()
                    .withName(STREAM_ID_ENV)
                    .withValue(stream.getId());
        kValuePairs.add(kvPair);

        kvPair = new KeyValuePair()
                .withName(WORKER_SYNC_PERIOD_ENV)
                .withValue(Long.toString(awsWorkerOrchestratorConfiguration.getWorkerSyncPeriod()));
        kValuePairs.add(kvPair);

        kvPair = new KeyValuePair()
                .withName(WORKER_BYTE_BUFFER_QUEUE_SIZE_ENV)
                .withValue(Integer.toString(awsWorkerOrchestratorConfiguration.getWorkerByteBufferQueueSize()));
        kValuePairs.add(kvPair);

        kvPair = new KeyValuePair()
                .withName(WORKER_FETCH_CONFIG_RETRIES_ENV)
                .withValue(Integer.toString(awsWorkerOrchestratorConfiguration.getWorkerFetchConfigRetries()));
        kValuePairs.add(kvPair);

        kvPair = new KeyValuePair()
                .withName(WORKER_FETCH_CONFIG_SYNC_INTERVAL_ENV)
                .withValue(Long.toString(awsWorkerOrchestratorConfiguration.getWorkerFetchConfigSyncInterval()));
        kValuePairs.add(kvPair);

        kvPair = new KeyValuePair()
                .withName(WORKER_BUFFER_SIZING_FACTOR_ENV)
                .withValue(Integer.toString(awsWorkerOrchestratorConfiguration.getWorkerBufferSizingFactor()));
        kValuePairs.add(kvPair);

        kvPair = new KeyValuePair()
                .withName(WORKER_DATADOG_ENABLED)
                .withValue(Boolean.toString(awsWorkerOrchestratorConfiguration.isWorkerDatadogEnabled()));
        kValuePairs.add(kvPair);

        kvPair = new KeyValuePair()
                .withName(WORKER_DATADOG_HOST)
                .withValue(awsWorkerOrchestratorConfiguration.getWorkerDatadogHost());
        kValuePairs.add(kvPair);
        
        kvPair = new KeyValuePair()
                .withName(WORKER_DATADOG_POLLING_FREQUENCY_MS)
                .withValue(Integer.toString(awsWorkerOrchestratorConfiguration.getWorkerDatadogPollingFrequencyMs()));
        kValuePairs.add(kvPair);
        
        kvPair = new KeyValuePair()
                .withName(WORKER_DATADOG_STEP_MS)
                .withValue(Integer.toString(awsWorkerOrchestratorConfiguration.getWorkerDatadogStepMs()));
        kValuePairs.add(kvPair);

        kvPair = new KeyValuePair()
            .withName(WORKER_JAVA_OPTIONS)
            .withValue(awsWorkerOrchestratorConfiguration.getIngestWorkerJavaFlags());
        kValuePairs.add(kvPair);

        kvPair = new KeyValuePair()
                .withName(STREAMS_CUSTOMER_ID)
                .withValue(awsWorkerOrchestratorConfiguration.getStreamsCustomerId());
        kValuePairs.add(kvPair);

        List<MountPoint> mountPoints = new LinkedList<>();
        
        MountPoint mp = new MountPoint()
                .withContainerPath(awsWorkerOrchestratorConfiguration.getVolumeMap().get(ETC_TDQG))
                .withSourceVolume(ETC_TDQG)
                .withReadOnly(false);
        mountPoints.add(mp);
        
        mp = new MountPoint()
                .withContainerPath(awsWorkerOrchestratorConfiguration.getVolumeMap().get(OPT_TDQG))
                .withSourceVolume(OPT_TDQG)
                .withReadOnly(false);
        mountPoints.add(mp);
        
        mp = new MountPoint()
                .withContainerPath(awsWorkerOrchestratorConfiguration.getVolumeMap().get(VAR_TDQG))
                .withSourceVolume(VAR_TDQG)
                .withReadOnly(false);
        mountPoints.add(mp);
        
        mp = new MountPoint()
                .withContainerPath(awsWorkerOrchestratorConfiguration.getVolumeMap().get(SHARED_MEMORY))
                .withSourceVolume(SHARED_MEMORY)
                .withReadOnly(false);
        mountPoints.add(mp);
        
        String awsLogGroup = "/ecs/" + awsWorkerOrchestratorConfiguration.getEcsCluster() + "/worker";
        logger.debug("region of container logs is {}", awsWorkerOrchestratorConfiguration.getRegion());
        logger.debug("the awsLogGroup is {}", awsLogGroup);
        var logOptions = new HashMap<String, String>();
        logOptions.put("awslogs-group", awsLogGroup);
        logOptions.put("awslogs-region", awsWorkerOrchestratorConfiguration.getRegion());
        logOptions.put("awslogs-stream-prefix", stream.getId());

        var logConfiguration = new LogConfiguration()
                                            .withLogDriver("awslogs")
                                            .withOptions(logOptions);
        
        //Minimal Container definition is name, image and environment
        return new ContainerDefinition()
                .withImage(ingestWorkerImageName())
                .withMemory(Integer.valueOf(awsWorkerOrchestratorConfiguration.getMemory()))
                .withEnvironment(kValuePairs)
                .withName(awsWorkerOrchestratorConfiguration.getIngestWorkerContainerName())
                .withMountPoints(mountPoints)
                .withLogConfiguration(logConfiguration);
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

        Volume v = new Volume().withName(ETC_TDQG)
                .withHost(new HostVolumeProperties().withSourcePath(awsWorkerOrchestratorConfiguration.getVolumeMap().get(ETC_TDQG)));
        volumes.add(v);

        v = new Volume().withName(OPT_TDQG)
                .withHost(new HostVolumeProperties().withSourcePath(awsWorkerOrchestratorConfiguration.getVolumeMap().get(OPT_TDQG)));
        volumes.add(v);

        v = new Volume().withName(VAR_TDQG)
                .withHost(new HostVolumeProperties().withSourcePath(awsWorkerOrchestratorConfiguration.getVolumeMap().get(VAR_TDQG)));
        volumes.add(v);
        
        v = new Volume().withName(SHARED_MEMORY)
                .withHost(new HostVolumeProperties().withSourcePath(awsWorkerOrchestratorConfiguration.getVolumeMap().get(SHARED_MEMORY)));
        volumes.add(v);
        
        RegisterTaskDefinitionRequest taskDefinitionRequest = new RegisterTaskDefinitionRequest()
                .withContainerDefinitions(ingestWorkerContainerDefinition)
                .withCpu(awsWorkerOrchestratorConfiguration.getCpus())
                .withMemory(awsWorkerOrchestratorConfiguration.getMemory())
                .withExecutionRoleArn(awsWorkerOrchestratorConfiguration.getExecutionRoleArn())
                .withTaskRoleArn(awsWorkerOrchestratorConfiguration.getTaskRoleArn())
                .withFamily(taskDefinitionName(streamId))
                .withVolumes(volumes);

        RegisterTaskDefinitionResult result;
        try {
            result = ecs.registerTaskDefinition(taskDefinitionRequest);
            int statusCode = result.getSdkHttpMetadata().getHttpStatusCode();
            if (statusCode != HttpStatus.SC_OK) {
                logger.error("Task definition register failed, streamId: {}, statusCode: {}, response: {}",
                        streamId, statusCode, result.getSdkResponseMetadata());
                throw new WorkerOrchestratorException("Task definition register failed, status code: "
                        + statusCode);
            }
        } catch (ServerException | ClientException | InvalidParameterException e) {
            String message = String.format("Task definition register failed, streamId: %s, error: %s",
                    streamId, e.getMessage());
            logger.error(message);
            throw new WorkerOrchestratorException(message);
        }
        return result.getTaskDefinition();
    }
    
    private Service spawnIngestWorkerTasks(Stream stream,
            TaskDefinition taskDefinition) throws WorkerOrchestratorException, StreamIdempotencyException {

        String ecsClusterName = awsWorkerOrchestratorConfiguration.getEcsCluster();
        String streamId = stream.getId();
        String capacityProviderName = AWSUtil.getCapacityProviderName(ecsClusterName);
        CapacityProviderStrategyItem capacityProviderStrategyItem =
                new CapacityProviderStrategyItem()
                .withCapacityProvider(capacityProviderName)
                .withBase(awsWorkerOrchestratorConfiguration.getCapacityProviderBase())
                .withWeight(awsWorkerOrchestratorConfiguration.getCapacityProviderWeight());

        PlacementStrategy placementStrategy = new PlacementStrategy()
                .withType(PlacementStrategyType.Binpack)
                .withField("cpu");

        CreateServiceRequest csr = new CreateServiceRequest()
                .withServiceName(serviceName(streamId))
                .withCluster(ecsClusterName)
                .withDesiredCount(stream.getStreamAllocationPlan().numberOfWorkers())
                .withTaskDefinition(taskDefinition.getFamily())
                .withCapacityProviderStrategy(capacityProviderStrategyItem)
                .withPlacementStrategy(placementStrategy);

        csr.setTags(createWorkerTags(streamId));

        Service ecsService;
        try {
            logger.info("Trying to create service {}", csr.getServiceName());
            CreateServiceResult result = ecs.createService(csr);
            int statusCode = result.getSdkHttpMetadata().getHttpStatusCode();
            if (statusCode != HttpStatus.SC_OK) {
                logger.error("Service could not be created, streamId: {}, statusCode: {}, response: {}",
                        streamId, statusCode, result.getSdkResponseMetadata());
                throw new WorkerOrchestratorException(
                        "Service could not be created, statusCode: " + statusCode);
            }
            logger.debug("Created ECS service, service/streamId: {}", streamId);
            ecsService = result.getService();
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
    
    private ListTasksResult waitForDesiredState(Stream stream, DesiredStatus desiredStatus, int desiredCount) throws WorkerTimedWaitException {

        return waitForDesiredState(stream.getId(), desiredStatus, desiredCount);
    }

    private ListTasksResult waitForDesiredState(String streamId, DesiredStatus desiredStatus, int desiredCount) throws WorkerTimedWaitException {
        // ECS does its best to calculate the final number of instances that need to be spun up based on the number of
        // tasks in the queue. Based on that, we can keep the delay constant to 10 minutes with 5 sec polling.
        // Typically, workers that find free capacity on a EC2 should come up quickly.
        // Workers that need a new EC2 instance will take a couple of minutes for the EC2 to come up first and then provision itself.

        // (120*5)sec / 60 = 10 minutes
        int retries = 120;
        ListTasksRequest listTasksRequest = new ListTasksRequest()
                .withCluster(awsWorkerOrchestratorConfiguration.getEcsCluster())
                .withServiceName(serviceName(streamId))
                .withDesiredStatus(desiredStatus);
        ListTasksResult result;
        while (true) {
            try {
                result = ecs.listTasks(listTasksRequest);
                int statusCode = result.getSdkHttpMetadata().getHttpStatusCode();
                if (statusCode != HttpStatus.SC_OK) {
                    String message = String.format("Could not list tasks, streamId: %s, statusCode: %s, response: %s",
                            streamId, statusCode, result.getSdkResponseMetadata());
                    logger.error(message);
                    throw new WorkerTimedWaitException(message);
                }
                if (result.getTaskArns().size() == desiredCount)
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
        
        logger.info("Running count: {}, streamId: {}", service.getRunningCount(), stream.getId());
        
        //wait till the desired state is reached
        waitForDesiredState(stream, DesiredStatus.RUNNING, service.getDesiredCount());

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

        UpdateServiceRequest req = new UpdateServiceRequest().withCluster(awsWorkerOrchestratorConfiguration.getEcsCluster())
                .withDesiredCount(0).withService(serviceName(streamId));

        UpdateServiceResult updateResult;
        try {
            updateResult = ecs.updateService(req);
            int statusCode = updateResult.getSdkHttpMetadata().getHttpStatusCode();
            if (statusCode != HttpStatus.SC_OK) {
                logger.error("Service could not be updated, streamId: {}, statusCode: {}, result: {}", streamId, statusCode, updateResult.getSdkResponseMetadata());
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
        DeleteServiceRequest deleteServiceRequest = new DeleteServiceRequest()
                .withService(serviceName(streamId)).withCluster(awsWorkerOrchestratorConfiguration.getEcsCluster()).withForce(true);

        DeleteServiceResult deleteResult;
        try {
            deleteResult = ecs.deleteService(deleteServiceRequest);
            int statusCode = deleteResult.getSdkHttpMetadata().getHttpStatusCode();
            if (statusCode != HttpStatus.SC_OK) {
                logger.error("Service could not be deleted, streamId: {}, statusCode: {}, result: {}", streamId, statusCode, deleteResult.getSdkResponseMetadata());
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

        DeregisterTaskDefinitionRequest request = new DeregisterTaskDefinitionRequest()
                .withTaskDefinition(deleteResult.getService().getTaskDefinition());
        DeregisterTaskDefinitionResult deregisterResult;
        try {
            deregisterResult = ecs.deregisterTaskDefinition(request);
            int statusCode = deleteResult.getSdkHttpMetadata().getHttpStatusCode();
            if (statusCode != HttpStatus.SC_OK) {
                logger.error("Could not deregister task definition, streamId: {}, statusCode: {}, result: {}", streamId, statusCode, deregisterResult.getSdkResponseMetadata());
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
            ListServicesResult batchOfServices = getNextBatchOfServices(lastToken);
            if (batchOfServices == null) return;

            for(var serviceArn: batchOfServices.getServiceArns()) {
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

            lastToken = batchOfServices.getNextToken();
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
                StopTaskRequest stopTaskRequest =
                        new StopTaskRequest()
                                .withCluster(awsWorkerOrchestratorConfiguration.getEcsCluster())
                                .withTask(workerSystemId);
                StopTaskResult result = ecs.stopTask(stopTaskRequest);
                int statusCode = result.getSdkHttpMetadata().getHttpStatusCode();
                if (statusCode != HttpStatus.SC_OK) {
                    logger.error("destroyWorkerInstance() Unable to stop worker task - streamId: {}, workerSystemId: {}, response: {}",
                        streamId, workerSystemId, result.getSdkResponseMetadata());
                    tryCount++;
                } else {
                    logger.info("destroyWorkerInstance() OK - streamId: {}, workerSystemId: {}", streamId, workerSystemId);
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

    private ListServicesResult getNextBatchOfServices(String lastToken) throws WorkerOrchestratorException {
        ListServicesResult result;
        try {
            var listServicesRequest =
                    new ListServicesRequest().withCluster(awsWorkerOrchestratorConfiguration.getEcsCluster()).withMaxResults(100).withNextToken(lastToken);
            result = ecs.listServices(listServicesRequest);
            int statusCode = result.getSdkHttpMetadata().getHttpStatusCode();
            if (statusCode != HttpStatus.SC_OK) {
                logger.error("Not able to get the list of services, statusCode: {}, result: {}", statusCode, result.getSdkResponseMetadata());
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
                .filter((Tag tag) -> tag.getKey()
                        .equals(STREAM_ID_ENV)).findFirst();
        if (streamIdTag.isEmpty()) {
            String errorMessage = MessageFormat.format("Unable to delete workers. Reason: Could not " +
                    "find {0} tag in worker service - {1}", STREAM_ID_ENV, serviceArn);
            logger.error(errorMessage);

            throw new WorkerOrchestratorException(errorMessage);
        }
        serviceNameByStreamId.putIfAbsent(streamIdTag.get().getValue(), serviceArn);
        return streamIdTag.get().getValue();
    }

    private List<Tag> getTags(String serviceArn) throws WorkerOrchestratorException {
        try{
            ListTagsForResourceRequest listTagsForResourceRequest = new ListTagsForResourceRequest().withResourceArn(serviceArn);
            ListTagsForResourceResult listTagsForResourceResult = ecs.listTagsForResource(listTagsForResourceRequest);
            int statusCode = listTagsForResourceResult.getSdkHttpMetadata().getHttpStatusCode();
            if (statusCode != HttpStatus.SC_OK) {
                logger.error("Not able to get the list of services, statusCode: {}, result: {}", statusCode, listTagsForResourceResult.getSdkResponseMetadata());
                throw new WorkerOrchestratorException("Unable to delete workers because list service failed: " + statusCode);
            }

            return listTagsForResourceResult.getTags();

        } catch (ServerException | ClientException | InvalidParameterException e) {
            throw new WorkerOrchestratorException(e.getMessage(), e);
        }
    }
}
