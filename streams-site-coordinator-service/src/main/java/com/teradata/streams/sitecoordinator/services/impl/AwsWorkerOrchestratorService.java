package com.teradata.streams.sitecoordinator.services.impl;

import java.util.List;
import java.util.stream.Collectors;

import javax.annotation.PostConstruct;

import org.apache.http.HttpStatus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;

import com.amazonaws.services.ecs.AmazonECS;
import com.amazonaws.services.ecs.AmazonECSClientBuilder;
import com.amazonaws.services.ecs.model.ClientException;
import com.amazonaws.services.ecs.model.ContainerDefinition;
import com.amazonaws.services.ecs.model.CreateServiceRequest;
import com.amazonaws.services.ecs.model.CreateServiceResult;
import com.amazonaws.services.ecs.model.DeleteServiceRequest;
import com.amazonaws.services.ecs.model.DeleteServiceResult;
import com.amazonaws.services.ecs.model.DeregisterTaskDefinitionRequest;
import com.amazonaws.services.ecs.model.DeregisterTaskDefinitionResult;
import com.amazonaws.services.ecs.model.InvalidParameterException;
import com.amazonaws.services.ecs.model.KeyValuePair;
import com.amazonaws.services.ecs.model.ListTasksRequest;
import com.amazonaws.services.ecs.model.ListTasksResult;
import com.amazonaws.services.ecs.model.RegisterTaskDefinitionRequest;
import com.amazonaws.services.ecs.model.RegisterTaskDefinitionResult;
import com.amazonaws.services.ecs.model.ServerException;
import com.amazonaws.services.ecs.model.Service;
import com.amazonaws.services.ecs.model.TaskDefinition;
import com.amazonaws.services.ecs.model.UpdateServiceRequest;
import com.amazonaws.services.ecs.model.UpdateServiceResult;
import com.teradata.streams.sitecoordinator.exceptions.WorkerOrchestratorException;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamStatus;
import com.teradata.streams.sitecoordinator.services.WorkerOrchestratorService;

/**
 * DefaultWorkerOrchestratorService is the AWS ECS orchestrator
 * @author sp186129
 *
 */
public class AwsWorkerOrchestratorService implements WorkerOrchestratorService {
    private static final Logger logger = LoggerFactory.getLogger(AwsWorkerOrchestratorService.class);

    @Value("${site-coordinator.site.region:us-west-1}")
    private String region;
    
    @Value("${site-coordinator.site.cluster:streams-mirage}")
    private String ecsCluster;
    
    @Value("${site-coordinator.site.launchType:EC2}")
    private String ecsLaunchType;
    
    @Value("${site-coordinator.site.worker.cpus:1024}")
    private String cpus;
    
    @Value("${site-coordinator.site.worker.memory:256}")
    private String memory;
    
    @Value("${site-coordinator.site.worker.role:ecsTaskExecutionRole}")
    private String executionRoleArn;
    
    @Value("${site-coordinator.site.worker.image:839396675571.dkr.ecr.us-west-1.amazonaws.com/streams-ingest-worker}")
    private String ingestWorkerImageName;
    
    @Value("${site-coordinator.site.worker.tag:ecsv0}")
    private String ingestWorkerImageTag;
    
    @Value("${site-coordinator.site.url:http://ec2-54-183-192-237.us-west-1.compute.amazonaws.com/}")
    private String siteUrl;
    
    @Value("${site-coordinator.site.ecsTaskWaitMs:1000}")
    private long taskCreationWaitIntervalMs;
    
    @Value("${site-coordinator.site.ecsTaskCreationWaitCount:4}")
    private int taskCreationWaitCount;
    
    @Value("${site-coordinator.site.worker.container:streams-ingest-worker}")
    private String ingestWorkerContainerName;
    
    private static String IW_TASK = "ingest-worker";
    
    private static String SITE_COORDINATOR_URL_ENV = "SITE_COORDINATOR_URL"; 
    
    private static String STREAM_ID_ENV = "STREAM_ID";
    
    private static String WORKER_ID_ENV = "WORKER_ID";
    
    private AmazonECS ecs;
    
    public AwsWorkerOrchestratorService() {
        this.ecs = AmazonECSClientBuilder.standard().withRegion(region).build();;
    }
    
    public AwsWorkerOrchestratorService(AmazonECS ecs) {
        this.ecs = ecs;
    }
    
    private String ingestWorkerImageName() {
        return ingestWorkerImageName.concat(":").concat(ingestWorkerImageTag);
    }
    
    private ContainerDefinition createIngestWorkerContainerDefinition(Stream stream) {
        KeyValuePair kvPair1 = new KeyValuePair();
        kvPair1.setName(SITE_COORDINATOR_URL_ENV);
        kvPair1.setValue(siteUrl);
        
        KeyValuePair kvPair2 = new KeyValuePair();
        kvPair2.setName(STREAM_ID_ENV);
        kvPair2.setValue(stream.getId());
        
        /*KeyValuePair kvPair3 = new KeyValuePair();
        kvPair3.setName(WORKER_ID_ENV);
        kvPair3.setValue("worker0");*/
        
        //Minimal Container definition is name, image and environment
        return new ContainerDefinition()
                .withImage(ingestWorkerImageName())
                .withEnvironment(kvPair1, kvPair2)
                .withName(ingestWorkerContainerName);
    }
    
    private String taskDefinitionName(Stream stream) {
        return stream.getId().concat("-").concat(IW_TASK);
    }
    
    private TaskDefinition createIngestWorkerTaskDefinition(Stream stream,
            ContainerDefinition ingestWorkerContainerDefinition) throws WorkerOrchestratorException {

        RegisterTaskDefinitionRequest taskDefinitionRequest = new RegisterTaskDefinitionRequest()
                .withContainerDefinitions(ingestWorkerContainerDefinition)
                .withCpu(cpus)
                .withMemory(memory)
                .withExecutionRoleArn(executionRoleArn)
                .withTaskRoleArn(executionRoleArn)
                .withFamily(taskDefinitionName(stream));

        RegisterTaskDefinitionResult result = null;
        try {
            result = ecs.registerTaskDefinition(taskDefinitionRequest);
            if (result.getSdkHttpMetadata().getHttpStatusCode() != HttpStatus.SC_OK) {
                logger.error("Task definition register failed:{}", result.getSdkResponseMetadata());
                throw new WorkerOrchestratorException("Task definition register failed, status code :"
                        + result.getSdkHttpMetadata().getHttpStatusCode());
            }
        } catch (ServerException | ClientException | InvalidParameterException e) {
            logger.error("Task definition register failed:{}", e);
            throw new WorkerOrchestratorException(e.getErrorMessage(), e);
        }
        return result.getTaskDefinition();
    }
    
    private Service spawnIngestWorkerTasks(Stream stream,
            TaskDefinition taskDefinition) throws WorkerOrchestratorException {
        
        CreateServiceRequest csr = new CreateServiceRequest()
                .withServiceName(stream.getId())
                .withCluster(ecsCluster)
                .withDesiredCount(stream.getStreamAllocationPlan().numberOfWorkers())
                .withTaskDefinition(taskDefinition.getFamily())
                .withLaunchType(ecsLaunchType);

        CreateServiceResult result = null;
        try {
            result = ecs.createService(csr);
            logger.info("Created ECS service:{}, status code:{}", stream.getId(),
                    result.getSdkHttpMetadata().getHttpStatusCode());
            if (result.getSdkHttpMetadata().getHttpStatusCode() != HttpStatus.SC_OK) {
                logger.error("Service could not be created, {}", result.getSdkResponseMetadata());
                throw new WorkerOrchestratorException(
                        "Service could not be created, code:" + result.getSdkHttpMetadata().getHttpStatusCode());
            }
        } catch (ServerException | ClientException | InvalidParameterException e) {
            logger.error("Service creation failed:{}", e);
            throw new WorkerOrchestratorException(e.getErrorMessage(), e);
        }
        return result.getService();
    }
    
    @Override
    public void spawnWorkers(Stream stream) throws WorkerOrchestratorException {
        /**
         * At the end of orchestrate step update the status of the task in the control
         * plane to CREATED
         */
        
        //The number of retries is taskCreationWaitCount * number_of_workers
        int retries = taskCreationWaitCount * stream.getStreamAllocationPlan().numberOfWorkers();
        //create a ingest worker container definition
        ContainerDefinition ingestWorkerContainerDefinition = createIngestWorkerContainerDefinition(stream);
        
        //create a task definiton in ecs
        TaskDefinition taskDefinition = createIngestWorkerTaskDefinition(stream, ingestWorkerContainerDefinition);
        
        //create an ECS service which spawns off ingest worker ECS tasks 
        Service service = spawnIngestWorkerTasks(stream, taskDefinition);
        
        while (service.getPendingCount() > 0) {
            try {
                Thread.sleep(taskCreationWaitIntervalMs);
                if (retries == 0) {
                    throw new WorkerOrchestratorException("Task creation incomplete");
                }
            } catch (InterruptedException e) {
                logger.error("Error while waiting:{}", e);
                //this is to satisfy sonar, this is the suggested solution
                Thread.currentThread().interrupt();
                throw new WorkerOrchestratorException(e.getMessage(), e);
            }
            retries--;
        }
        
        ListTasksRequest listTasksRequest = new ListTasksRequest()
                .withCluster(ecsCluster)
                .withServiceName(stream.getId());
        
        ListTasksResult result = ecs.listTasks(listTasksRequest);
        if (result.getSdkHttpMetadata().getHttpStatusCode() != HttpStatus.SC_OK) {
            logger.error("Service could not be created, {}", result.getSdkResponseMetadata());
            throw new WorkerOrchestratorException("Service could not be created, code:" + result.getSdkHttpMetadata().getHttpStatusCode());
        }
        
        //sample taskArn => arn:aws:ecs:us-west-1:839396675571:task/streams-mirage/3a998bd5ce3e4314a9a63a189bfdcb6a
        List<String> workerIds = result.getTaskArns().stream().map(taskArn -> {
           return taskArn.split(":")[5].split("/")[2]; 
        }).collect(Collectors.toList());
        
        //set the task ids as the worker ids 
        stream.getStreamAllocationPlan().setWorkerIds(workerIds);
        stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.CREATED);
    }

    @Override
    public void destroyWorkers(Stream stream) throws WorkerOrchestratorException {
       
        UpdateServiceRequest req = new UpdateServiceRequest().withCluster(ecsCluster)
                .withDesiredCount(0).withService(stream.getId());
        UpdateServiceResult result = null;
        try {
            result = ecs.updateService(req);
            logger.info("Service updated, code:" + result.getSdkHttpMetadata().getHttpStatusCode());
            if (result.getSdkHttpMetadata().getHttpStatusCode() != HttpStatus.SC_OK) {
                logger.error("Service could not be updated, {}", result.getSdkResponseMetadata());
                throw new WorkerOrchestratorException(
                        "Service could not be deleted, code:" + result.getSdkHttpMetadata().getHttpStatusCode());
            }
        } catch (ServerException | ClientException e) {
            logger.error("Service could not be updated, {}", e);
            throw new WorkerOrchestratorException(e.getMessage(), e);
        }
        
        DeleteServiceRequest deleteServiceRequest = new DeleteServiceRequest()
                .withService(stream.getId()).withCluster(ecsCluster);

        DeleteServiceResult res = null;
        try {
            res = ecs.deleteService(deleteServiceRequest);
            logger.info("Service deleted, code:" + res.getSdkHttpMetadata().getHttpStatusCode());
            if (result.getSdkHttpMetadata().getHttpStatusCode() != HttpStatus.SC_OK) {
                logger.error("Service could not be deleted, {}", result.getSdkResponseMetadata());
                throw new WorkerOrchestratorException(
                        "Service could not be deleted, code:" + result.getSdkHttpMetadata().getHttpStatusCode());
            }
        } catch (ServerException | ClientException e) {
            logger.error("Service could not be deleted, {}", e);
            throw new WorkerOrchestratorException(e.getMessage(), e);
        }

        stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.DELETED);
        
        DeregisterTaskDefinitionRequest request = new DeregisterTaskDefinitionRequest()
                .withTaskDefinition(taskDefinitionName(stream));
        DeregisterTaskDefinitionResult dtdr = null;
        try {
            dtdr = ecs.deregisterTaskDefinition(request);
            if (dtdr.getSdkHttpMetadata().getHttpStatusCode() != HttpStatus.SC_OK) {
                logger.error("Could not delete task definition, {}", result.getSdkResponseMetadata());
            }
        } catch (ServerException | ClientException e) {
            //TODO : Capture this metric, if deletion does not happen then report it
            logger.error("Could not delete task definition {}", e);
        }
    }
}
