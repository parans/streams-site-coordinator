package com.teradata.streams.sitecoordinator.services.impl;

import static org.junit.Assert.assertThrows;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;

import java.util.Arrays;
import java.util.LinkedList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicReference;

import com.amazonaws.services.ecs.model.*;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.teradata.streams.sitecoordinator.configurations.AwsWorkerOrchestratorConfiguration;
import com.teradata.streams.sitecoordinator.exceptions.StreamIdempotencyException;
import com.teradata.streams.sitecoordinator.services.utils.IdGenerator;
import com.teradata.streams.sitecoordinator.util.AWSUtil;
import com.teradata.streams.sitecoordinator.utils.MockModels;
import org.apache.http.HttpStatus;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.*;
import org.mockito.invocation.InvocationOnMock;
import org.mockito.stubbing.Answer;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;

import com.amazonaws.http.SdkHttpMetadata;
import com.amazonaws.services.ecs.AmazonECS;
import com.teradata.streams.sitecoordinator.ApplicationLauncher;
import com.teradata.streams.sitecoordinator.exceptions.WorkerOrchestratorException;
import com.teradata.streams.sitecoordinator.exceptions.WorkerTimedWaitException;
import com.teradata.streams.sitecoordinator.models.DefaultStreamAllocationStrategy;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamAllocationPlan;
import com.teradata.streams.sitecoordinator.models.StreamStatus;
import org.springframework.test.util.ReflectionTestUtils;

import static org.mockito.Mockito.*;

@ActiveProfiles("test")
@SpringBootTest(classes = ApplicationLauncher.class)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
public class AwsWorkerOrchestratorServiceTest {

    private static final String WORKER_PREFIX = "streams-worker-";
    public static AmazonECS amazonEcs = Mockito.mock(AmazonECS.class);
    private static final IdGenerator idGenerator = Mockito.mock(IdGenerator.class);
    
    ObjectMapper mapper = new ObjectMapper();
    private static MockedStatic<AWSUtil> mockUtil;
    
    private Stream stream;
    
    private AwsWorkerOrchestratorService spyOrchestrator;

    @Captor
    private ArgumentCaptor<String> streamIdArgumentCaptor;

    @TestConfiguration
    public static class AwsOrchestratorTestConfig {
        
        @Bean("awsTestOrchestratorService")
        public AwsWorkerOrchestratorService orchestrator() {
            return new AwsWorkerOrchestratorService(amazonEcs, idGenerator);
        }
    }
    
    @InjectMocks
    private AwsWorkerOrchestratorService orchestrator;

    @Autowired
    private AwsWorkerOrchestratorConfiguration awsWorkerOrchestratorConfiguration;

    @Mock
    private ExecutorService executorService;

    @BeforeEach
    public void setUp() {
       stream = mock(Stream.class);
       ReflectionTestUtils.setField(orchestrator, "awsWorkerOrchestratorConfiguration", awsWorkerOrchestratorConfiguration);
       ReflectionTestUtils.setField(orchestrator, "awsWorkerOrchestratorFixedThreadPool", executorService);

       mockUtil = Mockito.mockStatic(AWSUtil.class);
       spyOrchestrator = spy(orchestrator);

    }
    
    @AfterEach
    public void teardown() {
        //  To create a new mock, the existing static mock registration must be deregistered.
        mockUtil.close();
    }

    @Test
    public void testSpawnWorkers() throws WorkerOrchestratorException, WorkerTimedWaitException, StreamIdempotencyException, JsonProcessingException {
        
        SdkHttpMetadata httpMetadata = Mockito.mock(SdkHttpMetadata.class);
        TaskDefinition taskDef = Mockito.mock(TaskDefinition.class);
        Service service = Mockito.mock(Service.class);
        StreamStatus internalStatus = new StreamStatus();

        StreamAllocationPlan streamAllocationPlan = new StreamAllocationPlan("demostream", 1, 1, 
                new DefaultStreamAllocationStrategy(MockModels.getInstance().getPartitions(1)));
        RegisterTaskDefinitionResult taskDefResult = mock(RegisterTaskDefinitionResult.class);
        CreateServiceResult createServiceResult = mock(CreateServiceResult.class);
        ListTasksResult listTasksResult = mock(ListTasksResult.class);
        
        JsonNode jsonNode = mapper.readTree("{ \"ingest-worker.tag\" : \"dummy-tag\" }");
        
        when(stream.getId()).thenReturn("demostream");
        
        when(stream.getStreamAllocationPlan()).thenReturn(streamAllocationPlan);
        
        when(amazonEcs.registerTaskDefinition(any(RegisterTaskDefinitionRequest.class))).thenReturn(taskDefResult);
        
        when(taskDefResult.getSdkHttpMetadata()).thenReturn(httpMetadata);
        
        when(httpMetadata.getHttpStatusCode()).thenReturn(200);
        
        when(taskDefResult.getTaskDefinition()).thenReturn(taskDef);
        
        when(taskDef.getFamily()).thenReturn("lol");
        
        when(amazonEcs.createService(any(CreateServiceRequest.class))).thenReturn(createServiceResult);
        
        when(createServiceResult.getSdkHttpMetadata()).thenReturn(httpMetadata);
        
        when(createServiceResult.getService()).thenReturn(service);
        
        when(service.getDesiredCount()).thenReturn(streamAllocationPlan.numberOfWorkers());
        
        when(amazonEcs.listTasks(any(ListTasksRequest.class))).thenReturn(listTasksResult);
        
        when(listTasksResult.getSdkHttpMetadata()).thenReturn(httpMetadata);
        
        List<String> arns = new LinkedList<>();
        arns.add("arn:aws:ecs:us-west-1:839396675571:task/streams-mirage/3a998bd5ce3e4314a9a63a189bfdcb6a");
        when(listTasksResult.getTaskArns()).thenReturn(arns);
        
        when(stream.getStreamStatus()).thenReturn(internalStatus);
        
        mockUtil.when(() -> AWSUtil.getPropertiesFromSecretsManager(any(), any()))
                .thenReturn(jsonNode);
        
        orchestrator.spawnWorkers(stream);
        
        assertEquals(StreamStatus.STATE.CREATED, internalStatus.getCurrentState().get());
    }

    @Test
    public void testSpawnWorkers_listTasksThrowsServiceNotFoundException_shouldRetry() throws WorkerOrchestratorException, WorkerTimedWaitException, StreamIdempotencyException, JsonProcessingException {
        SdkHttpMetadata httpMetadata = Mockito.mock(SdkHttpMetadata.class);
        TaskDefinition taskDef = Mockito.mock(TaskDefinition.class);
        Service service = Mockito.mock(Service.class);
        StreamStatus internalStatus = new StreamStatus();
        StreamAllocationPlan streamAllocationPlan = new StreamAllocationPlan("demostream", 1, 1,
                new DefaultStreamAllocationStrategy(MockModels.getInstance().getPartitions(1)));
        RegisterTaskDefinitionResult taskDefResult = mock(RegisterTaskDefinitionResult.class);
        CreateServiceResult createServiceResult = mock(CreateServiceResult.class);
        ListTasksResult listTasksResult = mock(ListTasksResult.class);

        JsonNode jsonNode = mapper.readTree("{ \"ingest-worker.tag\" : \"dummy-tag\" }");
        
        when(stream.getId()).thenReturn("demostream");

        when(stream.getStreamAllocationPlan()).thenReturn(streamAllocationPlan);

        when(amazonEcs.registerTaskDefinition(any(RegisterTaskDefinitionRequest.class))).thenReturn(taskDefResult);

        when(taskDefResult.getSdkHttpMetadata()).thenReturn(httpMetadata);

        when(httpMetadata.getHttpStatusCode()).thenReturn(200);

        when(taskDefResult.getTaskDefinition()).thenReturn(taskDef);

        when(taskDef.getFamily()).thenReturn("lol");

        when(amazonEcs.createService(any(CreateServiceRequest.class))).thenReturn(createServiceResult);

        when(createServiceResult.getSdkHttpMetadata()).thenReturn(httpMetadata);

        when(createServiceResult.getService()).thenReturn(service);

        when(service.getDesiredCount()).thenReturn(streamAllocationPlan.numberOfWorkers());

        when(amazonEcs.listTasks(any(ListTasksRequest.class))).thenThrow(ServiceNotFoundException.class).thenReturn(listTasksResult);

        when(listTasksResult.getSdkHttpMetadata()).thenReturn(httpMetadata);

        List<String> arns = new LinkedList<>();
        arns.add("arn:aws:ecs:us-west-1:839396675571:task/streams-mirage/3a998bd5ce3e4314a9a63a189bfdcb6a");
        when(listTasksResult.getTaskArns()).thenReturn(arns);

        when(stream.getStreamStatus()).thenReturn(internalStatus);

        mockUtil.when(() -> AWSUtil.getPropertiesFromSecretsManager(any(), any()))
                .thenReturn(jsonNode);
        
        orchestrator.spawnWorkers(stream);

        assertEquals(StreamStatus.STATE.CREATED, internalStatus.getCurrentState().get());
    }

    @Test
    public void testSpawnWorkers_registerTaskDefinitionThrowsServerException_shouldThrowWorkerOrchestratorException() throws JsonProcessingException {
        StreamAllocationPlan streamAllocationPlan = new StreamAllocationPlan("demostream", 1, 1,
                new DefaultStreamAllocationStrategy(MockModels.getInstance().getPartitions(1)));

        JsonNode jsonNode = mapper.readTree("{ \"ingest-worker.tag\" : \"dummy-tag\" }");   
        
        when(stream.getId()).thenReturn("demostream");

        when(stream.getStreamAllocationPlan()).thenReturn(streamAllocationPlan);

        when(amazonEcs.registerTaskDefinition(any(RegisterTaskDefinitionRequest.class))).thenThrow(ServerException.class);

        mockUtil.when(() -> AWSUtil.getPropertiesFromSecretsManager(any(), any()))
                .thenReturn(jsonNode);
        
        Assertions.assertThrows(WorkerOrchestratorException.class,
                () -> orchestrator.spawnWorkers(stream));
    }

    @Test
    public void testSpawnWorkers_createServiceReturnsBadRequest_shouldThrowWorkerOrchestratorException() throws JsonProcessingException {
        SdkHttpMetadata httpMetadata = Mockito.mock(SdkHttpMetadata.class);
        SdkHttpMetadata clientServiceHttpMetadata = Mockito.mock(SdkHttpMetadata.class);
        TaskDefinition taskDef = Mockito.mock(TaskDefinition.class);

        StreamAllocationPlan streamAllocationPlan = new StreamAllocationPlan("demostream", 1, 1,
                new DefaultStreamAllocationStrategy(MockModels.getInstance().getPartitions(1)));
        RegisterTaskDefinitionResult taskDefResult = mock(RegisterTaskDefinitionResult.class);
        CreateServiceResult createServiceResult = mock(CreateServiceResult.class);

        JsonNode jsonNode = mapper.readTree("{ \"ingest-worker.tag\" : \"dummy-tag\" }");  
        
        when(stream.getId()).thenReturn("demostream");

        when(stream.getStreamAllocationPlan()).thenReturn(streamAllocationPlan);

        when(amazonEcs.registerTaskDefinition(any(RegisterTaskDefinitionRequest.class))).thenReturn(taskDefResult);

        when(taskDefResult.getSdkHttpMetadata()).thenReturn(httpMetadata);

        when(httpMetadata.getHttpStatusCode()).thenReturn(200);

        when(taskDefResult.getTaskDefinition()).thenReturn(taskDef);

        when(taskDef.getFamily()).thenReturn("task");

        when(amazonEcs.createService(any(CreateServiceRequest.class))).thenReturn(createServiceResult);

        mockUtil.when(() -> AWSUtil.getPropertiesFromSecretsManager(any(), any()))
                .thenReturn(jsonNode);
        
        when(createServiceResult.getSdkHttpMetadata()).thenReturn(clientServiceHttpMetadata);
        when(clientServiceHttpMetadata.getHttpStatusCode()).thenReturn(400);

        Assertions.assertThrows(WorkerOrchestratorException.class,
                () -> orchestrator.spawnWorkers(stream));
    }

    @Test
    public void testSpawnWorkers_createServiceThrowsServiceNotFoundException_shouldThrowWorkerOrchestratorException() throws JsonProcessingException{
        SdkHttpMetadata httpMetadata = Mockito.mock(SdkHttpMetadata.class);
        TaskDefinition taskDef = Mockito.mock(TaskDefinition.class);

        StreamAllocationPlan streamAllocationPlan = new StreamAllocationPlan("demostream", 1, 1,
                new DefaultStreamAllocationStrategy(MockModels.getInstance().getPartitions(1)));
        RegisterTaskDefinitionResult taskDefResult = mock(RegisterTaskDefinitionResult.class);

        JsonNode jsonNode = mapper.readTree("{ \"ingest-worker.tag\" : \"dummy-tag\" }");
        
        when(stream.getId()).thenReturn("demostream");

        when(stream.getStreamAllocationPlan()).thenReturn(streamAllocationPlan);

        when(amazonEcs.registerTaskDefinition(any(RegisterTaskDefinitionRequest.class))).thenReturn(taskDefResult);

        when(taskDefResult.getSdkHttpMetadata()).thenReturn(httpMetadata);

        when(httpMetadata.getHttpStatusCode()).thenReturn(200);

        when(taskDefResult.getTaskDefinition()).thenReturn(taskDef);

        when(taskDef.getFamily()).thenReturn("lol");
        
        mockUtil.when(() -> AWSUtil.getPropertiesFromSecretsManager(any(), any()))
                .thenReturn(jsonNode);

        when(amazonEcs.createService(any(CreateServiceRequest.class))).thenThrow(ServerException.class);

        Assertions.assertThrows(WorkerOrchestratorException.class,
                () -> orchestrator.spawnWorkers(stream));
    }

    @Test
    public void testSpawnWorkers_listTasksReturnsBadRequest_shouldThrowWorkerTimedWaitException() throws JsonProcessingException {
        SdkHttpMetadata httpMetadata = Mockito.mock(SdkHttpMetadata.class);
        SdkHttpMetadata listTasksHttpMetadata = Mockito.mock(SdkHttpMetadata.class);
        TaskDefinition taskDef = Mockito.mock(TaskDefinition.class);
        Service service = Mockito.mock(Service.class);
        StreamAllocationPlan streamAllocationPlan = new StreamAllocationPlan("demostream", 1, 1,
                new DefaultStreamAllocationStrategy(MockModels.getInstance().getPartitions(1)));
        RegisterTaskDefinitionResult taskDefResult = mock(RegisterTaskDefinitionResult.class);
        CreateServiceResult createServiceResult = mock(CreateServiceResult.class);
        ListTasksResult listTasksResult = mock(ListTasksResult.class);

        JsonNode jsonNode = mapper.readTree("{ \"ingest-worker.tag\" : \"dummy-tag\" }");   
        
        when(stream.getId()).thenReturn("demostream");

        when(stream.getStreamAllocationPlan()).thenReturn(streamAllocationPlan);

        when(amazonEcs.registerTaskDefinition(any(RegisterTaskDefinitionRequest.class))).thenReturn(taskDefResult);

        when(taskDefResult.getSdkHttpMetadata()).thenReturn(httpMetadata);

        when(httpMetadata.getHttpStatusCode()).thenReturn(200);

        when(taskDefResult.getTaskDefinition()).thenReturn(taskDef);

        when(taskDef.getFamily()).thenReturn("lol");

        when(amazonEcs.createService(any(CreateServiceRequest.class))).thenReturn(createServiceResult);

        when(createServiceResult.getSdkHttpMetadata()).thenReturn(httpMetadata);

        when(createServiceResult.getService()).thenReturn(service);

        when(service.getDesiredCount()).thenReturn(streamAllocationPlan.numberOfWorkers());

        when(amazonEcs.listTasks(any(ListTasksRequest.class))).thenReturn(listTasksResult);

        when(listTasksResult.getSdkHttpMetadata()).thenReturn(listTasksHttpMetadata);

        when(listTasksHttpMetadata.getHttpStatusCode()).thenReturn(400);

        mockUtil.when(() -> AWSUtil.getPropertiesFromSecretsManager(any(), any()))
                .thenReturn(jsonNode);
        
        Assertions.assertThrows(WorkerTimedWaitException.class,
                () -> orchestrator.spawnWorkers(stream));
    }

    @Test
    public void testSpawnWorkersThrowsOnFailure() throws JsonProcessingException{

        SdkHttpMetadata httpMetadata = Mockito.mock(SdkHttpMetadata.class);
        RegisterTaskDefinitionResult registerTaskDefinitionResult = Mockito.mock(RegisterTaskDefinitionResult.class);

        JsonNode jsonNode = mapper.readTree("{ \"ingest-worker.tag\" : \"dummy-tag\" }");

        mockUtil.when(() -> AWSUtil.getPropertiesFromSecretsManager(any(), any()))
                .thenReturn(jsonNode);
        
        doReturn(httpMetadata)
            .when(registerTaskDefinitionResult)
            .getSdkHttpMetadata();
    
        doReturn(404)
            .when(httpMetadata)
            .getHttpStatusCode();
        
        
        doReturn(registerTaskDefinitionResult)
            .when(amazonEcs)
            .registerTaskDefinition(any());

        doReturn("demostream")
            .when(stream)
            .getId();

        assertThrows("Failed to throw on 404 error" , WorkerOrchestratorException.class, 
            ()-> orchestrator.spawnWorkers(stream));
    }


    @Test
    public void testDestroyWorkers() throws WorkerOrchestratorException, WorkerTimedWaitException {
        SdkHttpMetadata httpMetadata = Mockito.mock(SdkHttpMetadata.class);
        StreamStatus internalStatus = new StreamStatus();
        UpdateServiceResult updateServiceResult = mock(UpdateServiceResult.class);
        DeleteServiceResult deleteServiceResult = mock(DeleteServiceResult.class);
        DescribeServicesResult describeResult = mock(DescribeServicesResult.class);
        DeregisterTaskDefinitionResult deregisterTaskDefinitionResult = mock(DeregisterTaskDefinitionResult.class);
        Service service = mock(Service.class);
        List<Service> services = Arrays.asList(service);
        ListTasksResult listTasksResult = mock(ListTasksResult.class);
        StreamAllocationPlan streamAllocationPlan = new StreamAllocationPlan("demostream", 1, 1, 
                new DefaultStreamAllocationStrategy(MockModels.getInstance().getPartitions(1)));
        
        when(stream.getId()).thenReturn("demostream"); 
        when(stream.getStreamAllocationPlan()).thenReturn(streamAllocationPlan);
        when(amazonEcs.updateService(any(UpdateServiceRequest.class))).thenReturn(updateServiceResult);
        when(updateServiceResult.getSdkHttpMetadata()).thenReturn(httpMetadata);
        when(httpMetadata.getHttpStatusCode()).thenReturn(200);
        
        when(amazonEcs.listTasks(any(ListTasksRequest.class))).thenReturn(listTasksResult);
        when(listTasksResult.getSdkHttpMetadata()).thenReturn(httpMetadata);
        when(amazonEcs.deleteService(any(DeleteServiceRequest.class))).thenReturn(deleteServiceResult);
        when(deleteServiceResult.getSdkHttpMetadata()).thenReturn(httpMetadata);
        when(deleteServiceResult.getService()).thenReturn(service);
        when(amazonEcs.describeServices(any())).thenReturn(describeResult);
        when(describeResult.getSdkHttpMetadata()).thenReturn(httpMetadata);
        when(describeResult.getServices()).thenReturn(services);
        when(describeResult.getServices().get(0).getStatus())
                .thenReturn("ACTIVE").thenReturn("DRAINING").thenReturn("INACTIVE");
        when(service.getTaskDefinition()).thenReturn("lolemlol:0");
        when(httpMetadata.getHttpStatusCode()).thenReturn(200);
        when(stream.getStreamStatus()).thenReturn(internalStatus);
        when(stream.getId()).thenReturn("demostream");
        when(amazonEcs.deregisterTaskDefinition(any(DeregisterTaskDefinitionRequest.class))).thenReturn(deregisterTaskDefinitionResult);
        when(deregisterTaskDefinitionResult.getSdkHttpMetadata()).thenReturn(httpMetadata);
        when(httpMetadata.getHttpStatusCode()).thenReturn(200);

        orchestrator.destroyWorkers(stream);
        
        assertEquals( StreamStatus.STATE.DELETED, internalStatus.getCurrentState().get());
    }

    @Test
    public void testDestroyWorkersWhenDecribeReturnsErrorOnRetrySuccess() throws WorkerOrchestratorException, WorkerTimedWaitException {
        SdkHttpMetadata httpMetadata = Mockito.mock(SdkHttpMetadata.class);
        SdkHttpMetadata describeMetadata = Mockito.mock(SdkHttpMetadata.class);
        StreamStatus internalStatus = new StreamStatus();
        UpdateServiceResult updateServiceResult = mock(UpdateServiceResult.class);
        DeleteServiceResult deleteServiceResult = mock(DeleteServiceResult.class);
        DescribeServicesResult describeResult = mock(DescribeServicesResult.class);
        DeregisterTaskDefinitionResult deregisterTaskDefinitionResult = mock(DeregisterTaskDefinitionResult.class);
        Service service = mock(Service.class);
        List<Service> services = Arrays.asList(service);
        ListTasksResult listTasksResult = mock(ListTasksResult.class);
        StreamAllocationPlan streamAllocationPlan = new StreamAllocationPlan("demostream", 1, 1, 
                new DefaultStreamAllocationStrategy(MockModels.getInstance().getPartitions(1)));
        
        when(stream.getId()).thenReturn("demostream"); 
        when(stream.getStreamAllocationPlan()).thenReturn(streamAllocationPlan);
        when(amazonEcs.updateService(any(UpdateServiceRequest.class))).thenReturn(updateServiceResult);
        when(updateServiceResult.getSdkHttpMetadata()).thenReturn(httpMetadata);
        when(httpMetadata.getHttpStatusCode()).thenReturn(200);
        
        when(amazonEcs.listTasks(any(ListTasksRequest.class))).thenReturn(listTasksResult);
        when(listTasksResult.getSdkHttpMetadata()).thenReturn(httpMetadata);
        when(amazonEcs.deleteService(any(DeleteServiceRequest.class))).thenReturn(deleteServiceResult);
        when(deleteServiceResult.getSdkHttpMetadata()).thenReturn(httpMetadata);
        when(deleteServiceResult.getService()).thenReturn(service);
        when(amazonEcs.describeServices(any())).thenReturn(describeResult);
        when(describeResult.getSdkHttpMetadata()).thenReturn(describeMetadata);
        when(describeResult.getServices()).thenReturn(services);
        when(describeResult.getServices().get(0).getStatus())
                .thenReturn("INACTIVE");
        when(service.getTaskDefinition()).thenReturn("lolemlol:0");
        when(describeMetadata.getHttpStatusCode()).thenReturn(500).thenReturn(200);
        when(stream.getStreamStatus()).thenReturn(internalStatus);
        when(stream.getId()).thenReturn("demostream");
        when(amazonEcs.deregisterTaskDefinition(any(DeregisterTaskDefinitionRequest.class))).thenReturn(deregisterTaskDefinitionResult);
        when(deregisterTaskDefinitionResult.getSdkHttpMetadata()).thenReturn(httpMetadata);
        when(httpMetadata.getHttpStatusCode()).thenReturn(200);

        orchestrator.destroyWorkers(stream);
        
        assertEquals( StreamStatus.STATE.DELETED, internalStatus.getCurrentState().get());
    }

    @Test
    public void testDestroyWorkersWhenServiceIsNotFoundReturnsSuccess() throws WorkerOrchestratorException, WorkerTimedWaitException {
        
        SdkHttpMetadata httpMetadata = Mockito.mock(SdkHttpMetadata.class);
        SdkHttpMetadata describeMetadata = Mockito.mock(SdkHttpMetadata.class);
        StreamStatus internalStatus = new StreamStatus();
        UpdateServiceResult updateServiceResult = mock(UpdateServiceResult.class);
        DeleteServiceResult deleteServiceResult = mock(DeleteServiceResult.class);
        DescribeServicesResult describeResult = mock(DescribeServicesResult.class);
        DeregisterTaskDefinitionResult deregisterTaskDefinitionResult = mock(DeregisterTaskDefinitionResult.class);
        Service service = mock(Service.class);
        List<Service> services = Arrays.asList(service);
        ListTasksResult listTasksResult = mock(ListTasksResult.class);
        StreamAllocationPlan streamAllocationPlan = new StreamAllocationPlan("demostream", 1, 1, 
                new DefaultStreamAllocationStrategy(MockModels.getInstance().getPartitions(1)));
        
        when(stream.getId()).thenReturn("demostream3"); 
        when(stream.getStreamAllocationPlan()).thenReturn(streamAllocationPlan);
        when(amazonEcs.updateService(any(UpdateServiceRequest.class))).thenReturn(updateServiceResult);
        when(updateServiceResult.getSdkHttpMetadata()).thenReturn(httpMetadata);
        when(httpMetadata.getHttpStatusCode()).thenReturn(200);
        
        when(amazonEcs.listTasks(any(ListTasksRequest.class))).thenReturn(listTasksResult);
        when(listTasksResult.getSdkHttpMetadata()).thenReturn(httpMetadata);
        when(amazonEcs.deleteService(any(DeleteServiceRequest.class))).thenReturn(deleteServiceResult);
        when(deleteServiceResult.getSdkHttpMetadata()).thenReturn(httpMetadata);
        when(deleteServiceResult.getService()).thenReturn(service);
        when(amazonEcs.describeServices(any())).thenReturn(describeResult);
        when(describeResult.getSdkHttpMetadata()).thenReturn(describeMetadata);
        when(describeResult.getServices()).thenReturn(services);
        when(describeResult.getServices().get(0).getStatus())
                .thenReturn("DRAINING").thenThrow(ServiceNotFoundException.class);
        when(service.getTaskDefinition()).thenReturn("lolemlol:0");
        when(describeMetadata.getHttpStatusCode()).thenReturn(500).thenReturn(200);
        when(stream.getStreamStatus()).thenReturn(internalStatus);
        when(stream.getId()).thenReturn("demostream");
        when(amazonEcs.deregisterTaskDefinition(any(DeregisterTaskDefinitionRequest.class))).thenReturn(deregisterTaskDefinitionResult);
        when(deregisterTaskDefinitionResult.getSdkHttpMetadata()).thenReturn(httpMetadata);
        when(httpMetadata.getHttpStatusCode()).thenReturn(200);

        orchestrator.destroyWorkers(stream);
        
        assertEquals( StreamStatus.STATE.DELETED, internalStatus.getCurrentState().get());
    }


    @Test
    public void testDestroyWorkersThrowsOn404()  throws WorkerOrchestratorException, WorkerTimedWaitException {

        SdkHttpMetadata httpMetadata = Mockito.mock(SdkHttpMetadata.class);
        UpdateServiceResult updateServiceResult = Mockito.mock(UpdateServiceResult.class);
        StreamAllocationPlan streamAllocationPlan = Mockito.mock(StreamAllocationPlan.class);

        doReturn(httpMetadata)
            .when(updateServiceResult)
            .getSdkHttpMetadata();
    
        doReturn(404)
            .when(httpMetadata)
            .getHttpStatusCode();
        
        doReturn(updateServiceResult)
            .when(amazonEcs)
            .updateService(any());

        doReturn("demostream")
            .when(stream)
            .getId();
        
        doReturn(streamAllocationPlan)
            .when(stream)
            .getStreamAllocationPlan();
        
        doReturn(4)
            .when(streamAllocationPlan)
            .numberOfWorkers();

        assertThrows("Failed to throw on 404 error" , WorkerOrchestratorException.class, 
            ()-> orchestrator.destroyWorkers(stream));
    }

    @Test
    public void testDestroyWorkers404OnDelete()  throws WorkerOrchestratorException, WorkerTimedWaitException {
        
        doThrow(ServerException.class)
            .when(amazonEcs)
            .updateService(any());

        doReturn("demostream")
            .when(stream)
            .getId();

        assertThrows("Failed to throw on 404 error" , WorkerOrchestratorException.class, 
            ()-> orchestrator.destroyWorkers("test stream"));
    }

    private LinkedList<Tag> createWorkerTags(String streamId) {
        var workerTags =  new LinkedList<Tag> ();
        workerTags.push(new Tag().withKey(AwsWorkerOrchestratorService.TYPE).withValue(AwsWorkerOrchestratorService.IW_TASK));
        workerTags.push(new Tag().withKey(AwsWorkerOrchestratorService.STREAM_ID_ENV).withValue(streamId));
        return workerTags;
    }

    @Test
    public void testDestroyAllWorkersHappyPath() throws WorkerOrchestratorException, WorkerTimedWaitException {

        var servicesArns= new LinkedList<String>();
        servicesArns.add("arn:aws:ecs:us-west-2:839396675571:service/vantage-streams-dev-TDICA03040DEV01/2ef0b690-4fd5-43a0-86ac-2ecbe0e944cc");
        servicesArns.add("arn:aws:ecs:us-west-2:839396675571:service/vantage-streams-dev-TDICA03040DEV01/875ecf32-fcde-4690-8947-e22573bca997");
        servicesArns.add("arn:aws:ecs:us-west-2:839396675571:service/vantage-streams-dev-TDICA03040DEV01/3bd21d1c-04d7-47d3-abf6-b20b277effd4");
        servicesArns.add("arn:aws:ecs:us-west-2:839396675571:service/vantage-streams-dev-TDICA03040DEV01/sc-service");

        var httpMetadata  = Mockito.mock(SdkHttpMetadata.class);
        var listServiceResult = Mockito.mock(ListServicesResult.class);
        var listTagsForResourceResult  = Mockito.mock(ListTagsForResourceResult.class);

        doReturn(httpMetadata)
            .when(listServiceResult)
            .getSdkHttpMetadata();
        
        doReturn(httpMetadata)
            .when(listTagsForResourceResult)
            .getSdkHttpMetadata();

        doReturn(200)
            .when(httpMetadata)
            .getHttpStatusCode();

        doReturn(servicesArns)
            .when(listServiceResult)
            .getServiceArns();

        doReturn(listServiceResult)
            .when(amazonEcs)
            .listServices(any());

        doReturn(listTagsForResourceResult)
            .when(amazonEcs)
            .listTagsForResource(any());

        doReturn(createWorkerTags("test"))
            .when(listTagsForResourceResult)
            .getTags();

        doNothing()
            .when(spyOrchestrator)
            .destroyWorkers(anyString());

        spyOrchestrator.deleteAllWorkers();

        verify(executorService, times(4))
                .submit(any(Runnable.class));
    }

    @Test
    public void testDestroyAllWorkersHappyPath_streamIdFromTagIsUsedToDestroyWorkers() throws WorkerOrchestratorException,
            WorkerTimedWaitException {

        var servicesArns= new LinkedList<String>();
        servicesArns.add("arn:aws:ecs:us-west-2:759396575531:service/streams-pravah01dev10/streams-worker-3f388658-57fe" +
                        "-4af2-a6fa-688496a283ea");

        var httpMetadata  = Mockito.mock(SdkHttpMetadata.class);
        var listServiceResult = Mockito.mock(ListServicesResult.class);
        var listTagsForResourceResult  = Mockito.mock(ListTagsForResourceResult.class);

        doReturn(httpMetadata)
                .when(listServiceResult)
                .getSdkHttpMetadata();

        doReturn(httpMetadata)
                .when(listTagsForResourceResult)
                .getSdkHttpMetadata();

        doReturn(200)
                .when(httpMetadata)
                .getHttpStatusCode();

        doReturn(servicesArns)
                .when(listServiceResult)
                .getServiceArns();

        doReturn(listServiceResult)
                .when(amazonEcs)
                .listServices(any());

        doReturn(listTagsForResourceResult)
                .when(amazonEcs)
                .listTagsForResource(any());

        doReturn(createWorkerTags("3f388658-57fe-4af2-a6fa-688496a283ea"))
                .when(listTagsForResourceResult)
                .getTags();

        doNothing()
                .when(spyOrchestrator)
                .destroyWorkers(anyString());

        spyOrchestrator.deleteAllWorkers();

        verify(executorService, times(1))
                .submit(any(Runnable.class));
    }

    @Test
    public void testDestoryAllWokersWithGreaterThan100Results() throws WorkerOrchestratorException, WorkerTimedWaitException {

        var servicesArns= new LinkedList<String>();
        servicesArns.add("arn:aws:ecs:us-west-2:839396675571:service/vantage-streams-dev-TDICA03040DEV01/2ef0b690-4fd5-43a0-86ac-2ecbe0e944cc");
        servicesArns.add("arn:aws:ecs:us-west-2:839396675571:service/vantage-streams-dev-TDICA03040DEV01/875ecf32-fcde-4690-8947-e22573bca997");
        servicesArns.add("arn:aws:ecs:us-west-2:839396675571:service/vantage-streams-dev-TDICA03040DEV01/3bd21d1c-04d7-47d3-abf6-b20b277effd4");
        servicesArns.add("arn:aws:ecs:us-west-2:839396675571:service/vantage-streams-dev-TDICA03040DEV01/sc-service");

        var httpMetadata  = Mockito.mock(SdkHttpMetadata.class);
        var listServiceResult = Mockito.mock(ListServicesResult.class);
        var listTagsForResourceResult  = Mockito.mock(ListTagsForResourceResult.class);

        doAnswer(new Answer<String>() {
            int counter = 0;
            public String answer(InvocationOnMock invocation) {
                if (counter >= 1) {
                    return null;
                }
                counter++;
                return "dummy";
            }
        }).when(listServiceResult)
            .getNextToken();

        doReturn(httpMetadata)
            .when(listServiceResult)
            .getSdkHttpMetadata();
        
        doReturn(httpMetadata)
            .when(listTagsForResourceResult)
            .getSdkHttpMetadata();

        doReturn(200)
            .when(httpMetadata)
            .getHttpStatusCode();

        doReturn(servicesArns)
            .when(listServiceResult)
            .getServiceArns();

        doReturn(listServiceResult)
            .when(amazonEcs)
            .listServices(any());
        
        doReturn(listTagsForResourceResult)
            .when(amazonEcs)
            .listTagsForResource(any());

        doReturn(createWorkerTags("test"))
            .when(listTagsForResourceResult)
            .getTags();

        doNothing()
            .when(spyOrchestrator)
            .destroyWorkers(anyString());

        // IN this test, we are making tags return empty
        // so all of them services must be 
        spyOrchestrator.deleteAllWorkers();

        verify(executorService, times(8))
                .submit(any(Runnable.class));
    }


    @Test
    public void testDestoryAllWokersWithOnlySiteCordinatorService() throws WorkerOrchestratorException, WorkerTimedWaitException {

        var servicesArns= new LinkedList<String>();
        servicesArns.add("arn:aws:ecs:us-west-2:839396675571:service/vantage-streams-dev-TDICA03040DEV01/sc-service");

        var httpMetadata  = Mockito.mock(SdkHttpMetadata.class);
        var listServiceResult = Mockito.mock(ListServicesResult.class);
        var listTagsForResourceResult  = Mockito.mock(ListTagsForResourceResult.class);

        doReturn(httpMetadata)
            .when(listServiceResult)
            .getSdkHttpMetadata();
        
        doReturn(httpMetadata)
            .when(listTagsForResourceResult)
            .getSdkHttpMetadata();

        doReturn(200)
            .when(httpMetadata)
            .getHttpStatusCode();

        doReturn(servicesArns)
            .when(listServiceResult)
            .getServiceArns();

        doReturn(listServiceResult)
            .when(amazonEcs)
            .listServices(any());
        
        doReturn(listTagsForResourceResult)
            .when(amazonEcs)
            .listTagsForResource(any());

        doReturn(new LinkedList<Tag>())
            .when(listTagsForResourceResult)
            .getTags();

        spyOrchestrator.deleteAllWorkers();

        verify(spyOrchestrator, never())
            .destroyWorkers(anyString());
    }

    @Test
    public void testAllDestroyWorkersThrowsOnFailure()  throws WorkerOrchestratorException, WorkerTimedWaitException {

        var servicesArns= new LinkedList<String>();
        servicesArns.add("arn:aws:ecs:us-west-2:839396675571:service/vantage-streams-dev-TDICA03040DEV01/sc-service");

        var httpMetadata  = Mockito.mock(SdkHttpMetadata.class);
        var listServiceResult = Mockito.mock(ListServicesResult.class);
        var listTagsForResourceResult  = Mockito.mock(ListTagsForResourceResult.class);

        doReturn(httpMetadata)
            .when(listServiceResult)
            .getSdkHttpMetadata();
        
        doReturn(httpMetadata)
            .when(listTagsForResourceResult)
            .getSdkHttpMetadata();

        doReturn(404)
            .when(httpMetadata)
            .getHttpStatusCode();

        doReturn(servicesArns)
            .when(listServiceResult)
            .getServiceArns();

        doReturn(listServiceResult)
            .when(amazonEcs)
            .listServices(any());
        
        doReturn(listTagsForResourceResult)
            .when(amazonEcs)
            .listTagsForResource(any());

        doReturn(new LinkedList<Tag>())
            .when(listTagsForResourceResult)
            .getTags();

        assertThrows("Failed to throw on 404 error" , WorkerOrchestratorException.class, 
            ()-> orchestrator.deleteAllWorkers());
    }


    @Test
    public void testAllDestroyWorkersThrowsOnFailureDuringThrow()  throws WorkerOrchestratorException, WorkerTimedWaitException {

        var servicesArns= new LinkedList<String>();
        servicesArns.add("arn:aws:ecs:us-west-2:839396675571:service/vantage-streams-dev-TDICA03040DEV01/sc-service");

        var listServiceResult = Mockito.mock(ListServicesResult.class);
        var listTagsForResourceResult  = Mockito.mock(ListTagsForResourceResult.class);


        doReturn(servicesArns)
            .when(listServiceResult)
            .getServiceArns();

        doThrow(ServerException.class)
            .when(amazonEcs)
            .listServices(any());
        
        doReturn(listTagsForResourceResult)
            .when(amazonEcs)
            .listTagsForResource(any());

        assertThrows("Failed to throw on 404 error" , WorkerOrchestratorException.class, 
            ()-> orchestrator.deleteAllWorkers());
    }

    @Test
    public void testAllDestroyWorkersThrowsOnFailureForGetTags()  throws WorkerOrchestratorException, WorkerTimedWaitException {

        var servicesArns= new LinkedList<String>();
        servicesArns.add("arn:aws:ecs:us-west-2:839396675571:service/vantage-streams-dev-TDICA03040DEV01/sc-service");

        var listServiceResult = Mockito.mock(ListServicesResult.class);
        var listTagsForResourceResult  = Mockito.mock(ListTagsForResourceResult.class);
        var httpMetadata  = Mockito.mock(SdkHttpMetadata.class);


        doReturn(servicesArns)
            .when(listServiceResult)
            .getServiceArns();

        doReturn(listServiceResult)
            .when(amazonEcs)
            .listServices(any());
        
        doReturn(httpMetadata)
            .when(listServiceResult)
            .getSdkHttpMetadata();
        
        doReturn(httpMetadata)
            .when(listTagsForResourceResult)
            .getSdkHttpMetadata();

        doReturn(200)
            .when(httpMetadata)
            .getHttpStatusCode();
        
        doThrow(ServerException.class)
            .when(amazonEcs)
            .listTagsForResource(any());

        assertThrows("Failed to throw on 404 error" , WorkerOrchestratorException.class, 
            ()-> orchestrator.deleteAllWorkers());
    }

    @Test
    public void testAllDestroyWorkers_couldNotFindStreamIdTag_shouldThrowWorkerOrchestratorException()
            throws WorkerOrchestratorException {
        // setup
        var servicesArns = new LinkedList<String>();
        servicesArns
                .add("arn:aws:ecs:us-west-2:759396575531:service/streams-pravah01dev10/streams-worker-3e1ec334-349d" +
                        "-44c5-a4b6-6748955bd168");
        servicesArns
                .add("arn:aws:ecs:us-west-2:759396575531:service/streams-pravah01dev10/streams-worker-3f388658-57fe" +
                        "-4af2-a6fa-688496a283ea");

        var httpMetadata = Mockito.mock(SdkHttpMetadata.class);
        var listServiceResult = Mockito.mock(ListServicesResult.class);
        var listTagsForResourceResult = Mockito.mock(ListTagsForResourceResult.class);

        doReturn(httpMetadata)
                .when(listServiceResult)
                .getSdkHttpMetadata();

        doReturn(httpMetadata)
                .when(listTagsForResourceResult)
                .getSdkHttpMetadata();

        doReturn(200)
                .when(httpMetadata)
                .getHttpStatusCode();

        doReturn(servicesArns)
                .when(listServiceResult)
                .getServiceArns();

        doReturn(listServiceResult)
                .when(amazonEcs)
                .listServices(any());

        doReturn(listTagsForResourceResult)
                .when(amazonEcs)
                .listTagsForResource(any());

        var workerTagsWithMissingStreamIdTag = new LinkedList<Tag>();
        workerTagsWithMissingStreamIdTag.push(new Tag().withKey(AwsWorkerOrchestratorService.TYPE)
                .withValue(AwsWorkerOrchestratorService.IW_TASK));

        doReturn(workerTagsWithMissingStreamIdTag)
                .when(listTagsForResourceResult)
                .getTags();

        doNothing()
                .when(spyOrchestrator)
                .destroyWorkers(anyString());

        // execute
        assertThrows("Unable to delete workers. Reason: Could not find STREAM_ID tag in worker service -" +
                        " arn:aws:ecs:us-west-2:759396575531:service/streams-pravah01dev10/" +
                        "streams-worker-3e1ec334-349d-44c5-a4b6-6748955bd168", WorkerOrchestratorException.class,
                () -> spyOrchestrator.deleteAllWorkers());

        // verify
        verify(spyOrchestrator, times(0))
                .destroyWorkers(anyString());
    }

    @Test
    public void testDestroyWorkerInstance_OK() {
        SdkHttpMetadata sdkHttpMetadata = Mockito.mock(SdkHttpMetadata.class);
        StopTaskResult stopTaskResult = new StopTaskResult();
        when(sdkHttpMetadata.getHttpStatusCode()).thenReturn(HttpStatus.SC_OK);
        stopTaskResult.setSdkHttpMetadata(sdkHttpMetadata);
        when(amazonEcs.stopTask(any(StopTaskRequest.class))).thenReturn(stopTaskResult);
        orchestrator.destroyWorkerInstance("dummy","dummySystemId");
        verify(amazonEcs,atLeast(1)).stopTask(any(StopTaskRequest.class));
    }

    @Test
    public void testDestroyWorkerInstance_FAIL() {
        SdkHttpMetadata sdkHttpMetadata = Mockito.mock(SdkHttpMetadata.class);
        StopTaskResult stopTaskResult = new StopTaskResult();
        when(sdkHttpMetadata.getHttpStatusCode()).thenReturn(HttpStatus.SC_CONFLICT);
        stopTaskResult.setSdkHttpMetadata(sdkHttpMetadata);
        when(amazonEcs.stopTask(any(StopTaskRequest.class))).thenReturn(stopTaskResult);
        orchestrator.destroyWorkerInstance("dummy","dummySystemId");
        verify(amazonEcs,atLeast(1)).stopTask(any(StopTaskRequest.class));
    }

    @Test
    public void testDestroyWorkerInstance_Exception() {
        SdkHttpMetadata sdkHttpMetadata = Mockito.mock(SdkHttpMetadata.class);
        StopTaskResult stopTaskResult = new StopTaskResult();
        when(sdkHttpMetadata.getHttpStatusCode()).thenThrow(ServerException.class);
        stopTaskResult.setSdkHttpMetadata(sdkHttpMetadata);
        when(amazonEcs.stopTask(any(StopTaskRequest.class))).thenReturn(stopTaskResult);
        orchestrator.destroyWorkerInstance("dummy","dummySystemId");
        verify(amazonEcs,atLeast(1)).stopTask(any(StopTaskRequest.class));
    }
    
    @Test
    void testServiceIsStillDeletedIfServiceNotActiveExceptionOccurs() throws WorkerOrchestratorException {
        Stream stream = Mockito.mock(Stream.class);
        when(stream.getId()).thenReturn("stream12345");
        when(idGenerator.generate()).thenReturn("abcd");
        
        UpdateServiceRequest updateServiceRequest = new UpdateServiceRequest().withCluster("")
                .withDesiredCount(0).withService(WORKER_PREFIX.concat("stream12345").concat("--abcd"));
        when(amazonEcs.updateService(updateServiceRequest))
                .thenThrow(ServiceNotActiveException.class);
        
        SdkHttpMetadata sdkHttpMetadata = Mockito.mock(SdkHttpMetadata.class);
        DeleteServiceResult result = Mockito.mock(DeleteServiceResult.class);
        Service mockService = Mockito.mock(Service.class);
        DeregisterTaskDefinitionResult taskDefinitionResult = Mockito.mock(DeregisterTaskDefinitionResult.class);
        DescribeServicesResult describeResult = mock(DescribeServicesResult.class);
        Service service = mock(Service.class);
        List<Service> services = Arrays.asList(service);

        
        when(sdkHttpMetadata.getHttpStatusCode()).thenReturn(HttpStatus.SC_OK);
        when(result.getService()).thenReturn(mockService);
        when(result.getSdkHttpMetadata()).thenReturn(sdkHttpMetadata);
        when(mockService.getTaskDefinition()).thenReturn("taskDefinition");
        when(taskDefinitionResult.getSdkHttpMetadata()).thenReturn(sdkHttpMetadata);
        when(amazonEcs.deleteService(any())).thenReturn(result);
        when(amazonEcs.describeServices(any())).thenReturn(describeResult);
        when(describeResult.getSdkHttpMetadata()).thenReturn(sdkHttpMetadata);
        when(describeResult.getServices()).thenReturn(services);
        when(describeResult.getServices().get(0).getStatus())
                .thenReturn("INACTIVE");
        
        StreamStatus status = Mockito.mock(StreamStatus.class);
        AtomicReference<StreamStatus.STATE> state = Mockito.mock(AtomicReference.class);
        when(stream.getStreamStatus()).thenReturn(status);
        when(status.getCurrentState()).thenReturn(state);
        
        orchestrator.destroyWorkers(stream);
        verify(amazonEcs)
                .deleteService(any());
        verify(amazonEcs)
                .deregisterTaskDefinition(any());
    }
    
    @Test
    void testServiceNotFoundExceptionWhenUpdatingServiceStopsGracefully() throws WorkerOrchestratorException {
        Stream stream = Mockito.mock(Stream.class);
        when(stream.getId()).thenReturn("notFound");

        UpdateServiceRequest updateServiceRequest = new UpdateServiceRequest().withCluster("")
                .withDesiredCount(0).withService("notFound");
        when(amazonEcs.updateService(updateServiceRequest))
                .thenThrow(ServiceNotFoundException.class);

        StreamStatus status = Mockito.mock(StreamStatus.class);
        AtomicReference<StreamStatus.STATE> state = Mockito.mock(AtomicReference.class);
        when(stream.getStreamStatus()).thenReturn(status);
        when(status.getCurrentState()).thenReturn(state);

        orchestrator.destroyWorkers(stream);
        
        DeleteServiceRequest deleteServiceRequest = new DeleteServiceRequest().withService("notFound")
                .withCluster("").withForce(true);
        verify(amazonEcs, times(0))
                .deleteService(deleteServiceRequest);
    }
    
    @Test
    void testServiceNotFoundExceptionWhenDeletingServiceStopsGracefully() {
        Stream stream = Mockito.mock(Stream.class);
        when(stream.getId()).thenReturn("doesNotExist");

        UpdateServiceRequest updateServiceRequest = new UpdateServiceRequest().withCluster("")
                .withDesiredCount(0).withService(WORKER_PREFIX.concat("doesNotExist"));
        UpdateServiceResult updateServiceResult = Mockito.mock(UpdateServiceResult.class);

        SdkHttpMetadata sdkHttpMetadata = Mockito.mock(SdkHttpMetadata.class);

        when(updateServiceResult.getSdkHttpMetadata()).thenReturn(sdkHttpMetadata);
        when(amazonEcs.updateService(updateServiceRequest)).thenReturn(updateServiceResult);
        
        when(sdkHttpMetadata.getHttpStatusCode()).thenReturn(HttpStatus.SC_OK);
        
        DeleteServiceRequest deleteServiceRequest = new DeleteServiceRequest().withService(
                WORKER_PREFIX.concat("doesNotExist"))
                .withCluster("").withForce(true);
        when(amazonEcs.deleteService(deleteServiceRequest))
                .thenThrow(ServiceNotFoundException.class);

        StreamStatus status = Mockito.mock(StreamStatus.class);
        AtomicReference<StreamStatus.STATE> state = Mockito.mock(AtomicReference.class);
        when(stream.getStreamStatus()).thenReturn(status);
        when(status.getCurrentState()).thenReturn(state);

        assertDoesNotThrow(() -> orchestrator.destroyWorkers(stream));
    }
}
