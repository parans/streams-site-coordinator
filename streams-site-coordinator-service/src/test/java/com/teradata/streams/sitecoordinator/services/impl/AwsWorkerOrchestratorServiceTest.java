package com.teradata.streams.sitecoordinator.services.impl;

import static org.junit.Assert.assertThrows;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;

import java.util.*;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicReference;

import software.amazon.awssdk.services.ecs.model.*;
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

import software.amazon.awssdk.http.SdkHttpResponse;
import software.amazon.awssdk.services.ecs.EcsClient;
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
    public static EcsClient amazonEcs = Mockito.mock(EcsClient.class);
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

        SdkHttpResponse httpMetadata = Mockito.mock(SdkHttpResponse.class);
        TaskDefinition taskDef = Mockito.mock(TaskDefinition.class);
        Service service = Mockito.mock(Service.class);
        StreamStatus internalStatus = new StreamStatus();

        StreamAllocationPlan streamAllocationPlan = new StreamAllocationPlan("demostream", 1, 1,
                new DefaultStreamAllocationStrategy(MockModels.getInstance().getPartitions(1)));
        RegisterTaskDefinitionResponse taskDefResult = mock(RegisterTaskDefinitionResponse.class);
        CreateServiceResponse createServiceResult = mock(CreateServiceResponse.class);
        ListTasksResponse listTasksResult = mock(ListTasksResponse.class);

        JsonNode jsonNode = mapper.readTree("{ \"ingest-worker.tag\" : \"dummy-tag\" }");

        when(stream.getId()).thenReturn("demostream");

        when(stream.getStreamAllocationPlan()).thenReturn(streamAllocationPlan);

        when(amazonEcs.registerTaskDefinition(any(RegisterTaskDefinitionRequest.class))).thenReturn(taskDefResult);

        when(taskDefResult.sdkHttpResponse()).thenReturn(httpMetadata);

        when(httpMetadata.statusCode()).thenReturn(200);

        when(taskDefResult.taskDefinition()).thenReturn(taskDef);

        when(taskDef.family()).thenReturn("taskDefinitionFamily");

        when(amazonEcs.createService(any(CreateServiceRequest.class))).thenReturn(createServiceResult);

        when(createServiceResult.sdkHttpResponse()).thenReturn(httpMetadata);

        when(createServiceResult.service()).thenReturn(service);

        when(service.desiredCount()).thenReturn(streamAllocationPlan.numberOfWorkers());

        when(amazonEcs.listTasks(any(ListTasksRequest.class))).thenReturn(listTasksResult);

        when(listTasksResult.sdkHttpResponse()).thenReturn(httpMetadata);

        List<String> arns = new LinkedList<>();
        arns.add("arn:aws:ecs:us-west-1:839396675571:task/streams-mirage/3a998bd5ce3e4314a9a63a189bfdcb6a");
        when(listTasksResult.taskArns()).thenReturn(arns);

        when(stream.getStreamStatus()).thenReturn(internalStatus);

        mockUtil.when(() -> AWSUtil.getPropertiesFromSecretsManager(any(), any()))
                .thenReturn(jsonNode);

        orchestrator.spawnWorkers(stream);

        assertEquals(StreamStatus.STATE.CREATED, internalStatus.getCurrentState().get());
    }

    @Test
    public void testSpawnWorkers_listTasksThrowsServiceNotFoundException_shouldRetry() throws WorkerOrchestratorException, WorkerTimedWaitException, StreamIdempotencyException, JsonProcessingException {
        SdkHttpResponse httpMetadata = Mockito.mock(SdkHttpResponse.class);
        TaskDefinition taskDef = Mockito.mock(TaskDefinition.class);
        Service service = Mockito.mock(Service.class);
        StreamStatus internalStatus = new StreamStatus();
        StreamAllocationPlan streamAllocationPlan = new StreamAllocationPlan("demostream", 1, 1,
                new DefaultStreamAllocationStrategy(MockModels.getInstance().getPartitions(1)));
        RegisterTaskDefinitionResponse taskDefResult = mock(RegisterTaskDefinitionResponse.class);
        CreateServiceResponse createServiceResult = mock(CreateServiceResponse.class);
        ListTasksResponse listTasksResult = mock(ListTasksResponse.class);

        JsonNode jsonNode = mapper.readTree("{ \"ingest-worker.tag\" : \"dummy-tag\" }");

        when(stream.getId()).thenReturn("demostream");

        when(stream.getStreamAllocationPlan()).thenReturn(streamAllocationPlan);

        when(amazonEcs.registerTaskDefinition(any(RegisterTaskDefinitionRequest.class))).thenReturn(taskDefResult);

        when(taskDefResult.sdkHttpResponse()).thenReturn(httpMetadata);

        when(httpMetadata.statusCode()).thenReturn(200);

        when(taskDefResult.taskDefinition()).thenReturn(taskDef);

        when(taskDef.family()).thenReturn("taskDefinitionFamily");

        when(amazonEcs.createService(any(CreateServiceRequest.class))).thenReturn(createServiceResult);

        when(createServiceResult.sdkHttpResponse()).thenReturn(httpMetadata);

        when(createServiceResult.service()).thenReturn(service);

        when(service.desiredCount()).thenReturn(streamAllocationPlan.numberOfWorkers());

        when(amazonEcs.listTasks(any(ListTasksRequest.class))).thenThrow(ServiceNotFoundException.class).thenReturn(listTasksResult);

        when(listTasksResult.sdkHttpResponse()).thenReturn(httpMetadata);

        List<String> arns = new LinkedList<>();
        arns.add("arn:aws:ecs:us-west-1:839396675571:task/streams-mirage/3a998bd5ce3e4314a9a63a189bfdcb6a");
        when(listTasksResult.taskArns()).thenReturn(arns);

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
        SdkHttpResponse httpMetadata = Mockito.mock(SdkHttpResponse.class);
        SdkHttpResponse clientServiceHttpMetadata = Mockito.mock(SdkHttpResponse.class);
        TaskDefinition taskDef = Mockito.mock(TaskDefinition.class);

        StreamAllocationPlan streamAllocationPlan = new StreamAllocationPlan("demostream", 1, 1,
                new DefaultStreamAllocationStrategy(MockModels.getInstance().getPartitions(1)));
        RegisterTaskDefinitionResponse taskDefResult = mock(RegisterTaskDefinitionResponse.class);
        CreateServiceResponse createServiceResult = mock(CreateServiceResponse.class);

        JsonNode jsonNode = mapper.readTree("{ \"ingest-worker.tag\" : \"dummy-tag\" }");

        when(stream.getId()).thenReturn("demostream");

        when(stream.getStreamAllocationPlan()).thenReturn(streamAllocationPlan);

        when(amazonEcs.registerTaskDefinition(any(RegisterTaskDefinitionRequest.class))).thenReturn(taskDefResult);

        when(taskDefResult.sdkHttpResponse()).thenReturn(httpMetadata);

        when(httpMetadata.statusCode()).thenReturn(200);

        when(taskDefResult.taskDefinition()).thenReturn(taskDef);

        when(taskDef.family()).thenReturn("taskDefinitionFamily");

        when(amazonEcs.createService(any(CreateServiceRequest.class))).thenReturn(createServiceResult);

        mockUtil.when(() -> AWSUtil.getPropertiesFromSecretsManager(any(), any()))
                .thenReturn(jsonNode);

        when(createServiceResult.sdkHttpResponse()).thenReturn(clientServiceHttpMetadata);
        when(clientServiceHttpMetadata.statusCode()).thenReturn(400);

        Assertions.assertThrows(WorkerOrchestratorException.class,
                () -> orchestrator.spawnWorkers(stream));
    }

    @Test
    public void testSpawnWorkers_createServiceThrowsServiceNotFoundException_shouldThrowWorkerOrchestratorException() throws JsonProcessingException{
        SdkHttpResponse httpMetadata = Mockito.mock(SdkHttpResponse.class);
        TaskDefinition taskDef = Mockito.mock(TaskDefinition.class);

        StreamAllocationPlan streamAllocationPlan = new StreamAllocationPlan("demostream", 1, 1,
                new DefaultStreamAllocationStrategy(MockModels.getInstance().getPartitions(1)));
        RegisterTaskDefinitionResponse taskDefResult = mock(RegisterTaskDefinitionResponse.class);

        JsonNode jsonNode = mapper.readTree("{ \"ingest-worker.tag\" : \"dummy-tag\" }");

        when(stream.getId()).thenReturn("demostream");

        when(stream.getStreamAllocationPlan()).thenReturn(streamAllocationPlan);

        when(amazonEcs.registerTaskDefinition(any(RegisterTaskDefinitionRequest.class))).thenReturn(taskDefResult);

        when(taskDefResult.sdkHttpResponse()).thenReturn(httpMetadata);

        when(httpMetadata.statusCode()).thenReturn(200);

        when(taskDefResult.taskDefinition()).thenReturn(taskDef);

        when(taskDef.family()).thenReturn("lol");

        mockUtil.when(() -> AWSUtil.getPropertiesFromSecretsManager(any(), any()))
                .thenReturn(jsonNode);

        when(amazonEcs.createService(any(CreateServiceRequest.class))).thenThrow(ServerException.class);

        Assertions.assertThrows(WorkerOrchestratorException.class,
                () -> orchestrator.spawnWorkers(stream));
    }

    @Test
    public void testSpawnWorkers_listTasksReturnsBadRequest_shouldThrowWorkerTimedWaitException() throws JsonProcessingException {
        SdkHttpResponse httpMetadata = Mockito.mock(SdkHttpResponse.class);
        SdkHttpResponse listTasksHttpMetadata = Mockito.mock(SdkHttpResponse.class);
        TaskDefinition taskDef = Mockito.mock(TaskDefinition.class);
        Service service = Mockito.mock(Service.class);
        StreamAllocationPlan streamAllocationPlan = new StreamAllocationPlan("demostream", 1, 1,
                new DefaultStreamAllocationStrategy(MockModels.getInstance().getPartitions(1)));
        RegisterTaskDefinitionResponse taskDefResult = mock(RegisterTaskDefinitionResponse.class);
        CreateServiceResponse createServiceResult = mock(CreateServiceResponse.class);
        ListTasksResponse listTasksResult = mock(ListTasksResponse.class);

        JsonNode jsonNode = mapper.readTree("{ \"ingest-worker.tag\" : \"dummy-tag\" }");

        when(stream.getId()).thenReturn("demostream");

        when(stream.getStreamAllocationPlan()).thenReturn(streamAllocationPlan);

        when(amazonEcs.registerTaskDefinition(any(RegisterTaskDefinitionRequest.class))).thenReturn(taskDefResult);

        when(taskDefResult.sdkHttpResponse()).thenReturn(httpMetadata);

        when(httpMetadata.statusCode()).thenReturn(200);

        when(taskDefResult.taskDefinition()).thenReturn(taskDef);

        when(taskDef.family()).thenReturn("taskDefinitionFamily");

        when(amazonEcs.createService(any(CreateServiceRequest.class))).thenReturn(createServiceResult);

        when(createServiceResult.sdkHttpResponse()).thenReturn(httpMetadata);

        when(createServiceResult.service()).thenReturn(service);

        when(service.desiredCount()).thenReturn(streamAllocationPlan.numberOfWorkers());

        when(amazonEcs.listTasks(any(ListTasksRequest.class))).thenReturn(listTasksResult);

        when(listTasksResult.sdkHttpResponse()).thenReturn(listTasksHttpMetadata);

        when(listTasksHttpMetadata.statusCode()).thenReturn(400);

        mockUtil.when(() -> AWSUtil.getPropertiesFromSecretsManager(any(), any()))
                .thenReturn(jsonNode);

        Assertions.assertThrows(WorkerTimedWaitException.class,
                () -> orchestrator.spawnWorkers(stream));
    }

    @Test
    public void testSpawnWorkersThrowsOnFailure() throws JsonProcessingException{

        SdkHttpResponse httpMetadata = Mockito.mock(SdkHttpResponse.class);
        RegisterTaskDefinitionResponse registerTaskDefinitionResult = Mockito.mock(RegisterTaskDefinitionResponse.class);

        JsonNode jsonNode = mapper.readTree("{ \"ingest-worker.tag\" : \"dummy-tag\" }");

        mockUtil.when(() -> AWSUtil.getPropertiesFromSecretsManager(any(), any()))
                .thenReturn(jsonNode);

        doReturn(httpMetadata)
                .when(registerTaskDefinitionResult)
                .sdkHttpResponse();

        doReturn(404)
                .when(httpMetadata)
                .statusCode();


        doReturn(registerTaskDefinitionResult)
                .when(amazonEcs)
                .registerTaskDefinition(any(RegisterTaskDefinitionRequest.class));

        doReturn("demostream")
                .when(stream)
                .getId();

        assertThrows("Failed to throw on 404 error" , WorkerOrchestratorException.class,
                ()-> orchestrator.spawnWorkers(stream));
    }


    @Test
    public void testDestroyWorkers() throws WorkerOrchestratorException, WorkerTimedWaitException {
        SdkHttpResponse httpMetadata = Mockito.mock(SdkHttpResponse.class);
        StreamStatus internalStatus = new StreamStatus();
        UpdateServiceResponse updateServiceResult = mock(UpdateServiceResponse.class);
        DeleteServiceResponse deleteServiceResult = mock(DeleteServiceResponse.class);
        DescribeServicesResponse describeResult = mock(DescribeServicesResponse.class);
        DeregisterTaskDefinitionResponse deregisterTaskDefinitionResult = mock(DeregisterTaskDefinitionResponse.class);
        Service service = mock(Service.class);
        List<Service> services = Arrays.asList(service);
        ListTasksResponse listTasksResult = mock(ListTasksResponse.class);
        StreamAllocationPlan streamAllocationPlan = new StreamAllocationPlan("demostream", 1, 1,
                new DefaultStreamAllocationStrategy(MockModels.getInstance().getPartitions(1)));

        when(stream.getId()).thenReturn("demostream");
        when(stream.getStreamAllocationPlan()).thenReturn(streamAllocationPlan);
        when(amazonEcs.updateService(any(UpdateServiceRequest.class))).thenReturn(updateServiceResult);
        when(updateServiceResult.sdkHttpResponse()).thenReturn(httpMetadata);
        when(httpMetadata.statusCode()).thenReturn(200);

        when(amazonEcs.listTasks(any(ListTasksRequest.class))).thenReturn(listTasksResult);
        when(listTasksResult.sdkHttpResponse()).thenReturn(httpMetadata);
        when(amazonEcs.deleteService(any(DeleteServiceRequest.class))).thenReturn(deleteServiceResult);
        when(deleteServiceResult.sdkHttpResponse()).thenReturn(httpMetadata);
        when(deleteServiceResult.service()).thenReturn(service);
        when(amazonEcs.describeServices(any(DescribeServicesRequest.class))).thenReturn(describeResult);
        when(describeResult.sdkHttpResponse()).thenReturn(httpMetadata);
        when(describeResult.services()).thenReturn(services);
        when(describeResult.services().get(0).status())
                .thenReturn("ACTIVE").thenReturn("DRAINING").thenReturn("INACTIVE");
        when(service.taskDefinition()).thenReturn("taskDefinition");
        when(httpMetadata.statusCode()).thenReturn(200);
        when(stream.getStreamStatus()).thenReturn(internalStatus);
        when(stream.getId()).thenReturn("demostream");
        when(amazonEcs.deregisterTaskDefinition(any(DeregisterTaskDefinitionRequest.class))).thenReturn(deregisterTaskDefinitionResult);
        when(deregisterTaskDefinitionResult.sdkHttpResponse()).thenReturn(httpMetadata);
        when(httpMetadata.statusCode()).thenReturn(200);

        orchestrator.destroyWorkers(stream);

        assertEquals( StreamStatus.STATE.DELETED, internalStatus.getCurrentState().get());
    }

    @Test
    public void testDestroyWorkersWhenDecribeReturnsErrorOnRetrySuccess() throws WorkerOrchestratorException, WorkerTimedWaitException {
        SdkHttpResponse httpMetadata = Mockito.mock(SdkHttpResponse.class);
        SdkHttpResponse describeMetadata = Mockito.mock(SdkHttpResponse.class);
        StreamStatus internalStatus = new StreamStatus();
        UpdateServiceResponse updateServiceResult = mock(UpdateServiceResponse.class);
        DeleteServiceResponse deleteServiceResult = mock(DeleteServiceResponse.class);
        DescribeServicesResponse describeResult = mock(DescribeServicesResponse.class);
        DeregisterTaskDefinitionResponse deregisterTaskDefinitionResult = mock(DeregisterTaskDefinitionResponse.class);
        Service service = mock(Service.class);
        List<Service> services = Arrays.asList(service);
        ListTasksResponse listTasksResult = mock(ListTasksResponse.class);
        StreamAllocationPlan streamAllocationPlan = new StreamAllocationPlan("demostream", 1, 1,
                new DefaultStreamAllocationStrategy(MockModels.getInstance().getPartitions(1)));

        when(stream.getId()).thenReturn("demostream");
        when(stream.getStreamAllocationPlan()).thenReturn(streamAllocationPlan);
        when(amazonEcs.updateService(any(UpdateServiceRequest.class))).thenReturn(updateServiceResult);
        when(updateServiceResult.sdkHttpResponse()).thenReturn(httpMetadata);
        when(httpMetadata.statusCode()).thenReturn(200);

        when(amazonEcs.listTasks(any(ListTasksRequest.class))).thenReturn(listTasksResult);
        when(listTasksResult.sdkHttpResponse()).thenReturn(httpMetadata);
        when(amazonEcs.deleteService(any(DeleteServiceRequest.class))).thenReturn(deleteServiceResult);
        when(deleteServiceResult.sdkHttpResponse()).thenReturn(httpMetadata);
        when(deleteServiceResult.service()).thenReturn(service);
        when(amazonEcs.describeServices(any(DescribeServicesRequest.class))).thenReturn(describeResult);
        when(describeResult.sdkHttpResponse()).thenReturn(describeMetadata);
        when(describeResult.services()).thenReturn(services);
        when(describeResult.services().get(0).status())
                .thenReturn("INACTIVE");
        when(service.taskDefinition()).thenReturn("lolemlol:0");
        when(describeMetadata.statusCode()).thenReturn(500).thenReturn(200);
        when(stream.getStreamStatus()).thenReturn(internalStatus);
        when(stream.getId()).thenReturn("demostream");
        when(amazonEcs.deregisterTaskDefinition(any(DeregisterTaskDefinitionRequest.class))).thenReturn(deregisterTaskDefinitionResult);
        when(deregisterTaskDefinitionResult.sdkHttpResponse()).thenReturn(httpMetadata);
        when(httpMetadata.statusCode()).thenReturn(200);

        orchestrator.destroyWorkers(stream);

        assertEquals( StreamStatus.STATE.DELETED, internalStatus.getCurrentState().get());
    }

    @Test
    public void testDestroyWorkersWhenServiceIsNotFoundReturnsSuccess() throws WorkerOrchestratorException, WorkerTimedWaitException {

        SdkHttpResponse httpMetadata = Mockito.mock(SdkHttpResponse.class);
        SdkHttpResponse describeMetadata = Mockito.mock(SdkHttpResponse.class);
        StreamStatus internalStatus = new StreamStatus();
        UpdateServiceResponse updateServiceResult = mock(UpdateServiceResponse.class);
        DeleteServiceResponse deleteServiceResult = mock(DeleteServiceResponse.class);
        DescribeServicesResponse describeResult = mock(DescribeServicesResponse.class);
        DeregisterTaskDefinitionResponse deregisterTaskDefinitionResult = mock(DeregisterTaskDefinitionResponse.class);
        Service service = mock(Service.class);
        List<Service> services = Arrays.asList(service);
        ListTasksResponse listTasksResult = mock(ListTasksResponse.class);
        StreamAllocationPlan streamAllocationPlan = new StreamAllocationPlan("demostream", 1, 1,
                new DefaultStreamAllocationStrategy(MockModels.getInstance().getPartitions(1)));

        when(stream.getId()).thenReturn("demostream3");
        when(stream.getStreamAllocationPlan()).thenReturn(streamAllocationPlan);
        when(amazonEcs.updateService(any(UpdateServiceRequest.class))).thenReturn(updateServiceResult);
        when(updateServiceResult.sdkHttpResponse()).thenReturn(httpMetadata);
        when(httpMetadata.statusCode()).thenReturn(200);

        when(amazonEcs.listTasks(any(ListTasksRequest.class))).thenReturn(listTasksResult);
        when(listTasksResult.sdkHttpResponse()).thenReturn(httpMetadata);
        when(amazonEcs.deleteService(any(DeleteServiceRequest.class))).thenReturn(deleteServiceResult);
        when(deleteServiceResult.sdkHttpResponse()).thenReturn(httpMetadata);
        when(deleteServiceResult.service()).thenReturn(service);
        when(amazonEcs.describeServices(any(DescribeServicesRequest.class))).thenReturn(describeResult);
        when(describeResult.sdkHttpResponse()).thenReturn(describeMetadata);
        when(describeResult.services()).thenReturn(services);
        when(describeResult.services().get(0).status())
                .thenReturn("DRAINING").thenThrow(ServiceNotFoundException.class);
        when(service.taskDefinition()).thenReturn("taskDefinition");
        when(describeMetadata.statusCode()).thenReturn(500).thenReturn(200);
        when(stream.getStreamStatus()).thenReturn(internalStatus);
        when(stream.getId()).thenReturn("demostream");
        when(amazonEcs.deregisterTaskDefinition(any(DeregisterTaskDefinitionRequest.class))).thenReturn(deregisterTaskDefinitionResult);
        when(deregisterTaskDefinitionResult.sdkHttpResponse()).thenReturn(httpMetadata);
        when(httpMetadata.statusCode()).thenReturn(200);

        orchestrator.destroyWorkers(stream);

        assertEquals( StreamStatus.STATE.DELETED, internalStatus.getCurrentState().get());
    }


    @Test
    public void testDestroyWorkersThrowsOn404()  throws WorkerOrchestratorException, WorkerTimedWaitException {

        SdkHttpResponse httpMetadata = Mockito.mock(SdkHttpResponse.class);
        UpdateServiceResponse updateServiceResult = Mockito.mock(UpdateServiceResponse.class);
        StreamAllocationPlan streamAllocationPlan = Mockito.mock(StreamAllocationPlan.class);

        doReturn(httpMetadata)
                .when(updateServiceResult)
                .sdkHttpResponse();

        doReturn(404)
                .when(httpMetadata)
                .statusCode();

        doReturn(updateServiceResult)
                .when(amazonEcs)
                .updateService(any(UpdateServiceRequest.class));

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
                .updateService(any(UpdateServiceRequest.class));

        doReturn("demostream")
                .when(stream)
                .getId();

        assertThrows("Failed to throw on 404 error" , WorkerOrchestratorException.class,
                ()-> orchestrator.destroyWorkers("test stream"));
    }

    private LinkedList<Tag> createWorkerTags(String streamId) {
        var workerTags =  new LinkedList<Tag> ();
        workerTags.push(Tag.builder().key(AwsWorkerOrchestratorService.TYPE).value(AwsWorkerOrchestratorService.IW_TASK)
                .build());
        workerTags.push(Tag.builder().key(AwsWorkerOrchestratorService.STREAM_ID_ENV).value(streamId).build());
        return workerTags;
    }

    @Test
    public void testDestroyAllWorkersHappyPath() throws WorkerOrchestratorException, WorkerTimedWaitException {

        var servicesArns= new LinkedList<String>();
        servicesArns.add("arn:aws:ecs:us-west-2:839396675571:service/vantage-streams-dev-TDICA03040DEV01/2ef0b690-4fd5-43a0-86ac-2ecbe0e944cc");
        servicesArns.add("arn:aws:ecs:us-west-2:839396675571:service/vantage-streams-dev-TDICA03040DEV01/875ecf32-fcde-4690-8947-e22573bca997");
        servicesArns.add("arn:aws:ecs:us-west-2:839396675571:service/vantage-streams-dev-TDICA03040DEV01/3bd21d1c-04d7-47d3-abf6-b20b277effd4");
        servicesArns.add("arn:aws:ecs:us-west-2:839396675571:service/vantage-streams-dev-TDICA03040DEV01/sc-service");

        var httpMetadata  = Mockito.mock(SdkHttpResponse.class);
        var listServiceResult = Mockito.mock(ListServicesResponse.class);
        var listTagsForResourceResult  = Mockito.mock(ListTagsForResourceResponse.class);

        doReturn(httpMetadata)
                .when(listServiceResult)
                .sdkHttpResponse();

        doReturn(httpMetadata)
                .when(listTagsForResourceResult)
                .sdkHttpResponse();

        doReturn(200)
                .when(httpMetadata)
                .statusCode();

        doReturn(servicesArns)
                .when(listServiceResult)
                .serviceArns();

        doReturn(listServiceResult)
                .when(amazonEcs)
                .listServices(any(ListServicesRequest.class));

        doReturn(listTagsForResourceResult)
                .when(amazonEcs)
                .listTagsForResource(any(ListTagsForResourceRequest.class));

        doReturn(createWorkerTags("test"))
                .when(listTagsForResourceResult)
                .tags();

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

        var httpMetadata  = Mockito.mock(SdkHttpResponse.class);
        var listServiceResult = Mockito.mock(ListServicesResponse.class);
        var listTagsForResourceResult  = Mockito.mock(ListTagsForResourceResponse.class);

        doReturn(httpMetadata)
                .when(listServiceResult)
                .sdkHttpResponse();

        doReturn(httpMetadata)
                .when(listTagsForResourceResult)
                .sdkHttpResponse();

        doReturn(200)
                .when(httpMetadata)
                .statusCode();

        doReturn(servicesArns)
                .when(listServiceResult)
                .serviceArns();

        doReturn(listServiceResult)
                .when(amazonEcs)
                .listServices(any(ListServicesRequest.class));

        doReturn(listTagsForResourceResult)
                .when(amazonEcs)
                .listTagsForResource(any(ListTagsForResourceRequest.class));

        doReturn(createWorkerTags("3f388658-57fe-4af2-a6fa-688496a283ea"))
                .when(listTagsForResourceResult)
                .tags();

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

        var httpMetadata  = Mockito.mock(SdkHttpResponse.class);
        var listServiceResult = Mockito.mock(ListServicesResponse.class);
        var listTagsForResourceResult  = Mockito.mock(ListTagsForResourceResponse.class);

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
                .nextToken();

        doReturn(httpMetadata)
                .when(listServiceResult)
                .sdkHttpResponse();

        doReturn(httpMetadata)
                .when(listTagsForResourceResult)
                .sdkHttpResponse();

        doReturn(200)
                .when(httpMetadata)
                .statusCode();

        doReturn(servicesArns)
                .when(listServiceResult)
                .serviceArns();

        doReturn(listServiceResult)
                .when(amazonEcs)
                .listServices(any(ListServicesRequest.class));

        doReturn(listTagsForResourceResult)
                .when(amazonEcs)
                .listTagsForResource(any(ListTagsForResourceRequest.class));

        doReturn(createWorkerTags("test"))
                .when(listTagsForResourceResult)
                .tags();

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

        var httpMetadata  = Mockito.mock(SdkHttpResponse.class);
        var listServiceResult = Mockito.mock(ListServicesResponse.class);
        var listTagsForResourceResult  = Mockito.mock(ListTagsForResourceResponse.class);

        doReturn(httpMetadata)
                .when(listServiceResult)
                .sdkHttpResponse();

        doReturn(httpMetadata)
                .when(listTagsForResourceResult)
                .sdkHttpResponse();

        doReturn(200)
                .when(httpMetadata)
                .statusCode();

        doReturn(servicesArns)
                .when(listServiceResult)
                .serviceArns();

        doReturn(listServiceResult)
                .when(amazonEcs)
                .listServices(any(ListServicesRequest.class));

        doReturn(listTagsForResourceResult)
                .when(amazonEcs)
                .listTagsForResource(any(ListTagsForResourceRequest.class));

        doReturn(new LinkedList<Tag>())
                .when(listTagsForResourceResult)
                .tags();

        spyOrchestrator.deleteAllWorkers();

        verify(spyOrchestrator, never())
                .destroyWorkers(anyString());
    }

    @Test
    public void testAllDestroyWorkersThrowsOnFailure()  throws WorkerOrchestratorException, WorkerTimedWaitException {

        var servicesArns= new LinkedList<String>();
        servicesArns.add("arn:aws:ecs:us-west-2:839396675571:service/vantage-streams-dev-TDICA03040DEV01/sc-service");

        var httpMetadata  = Mockito.mock(SdkHttpResponse.class);
        var listServiceResult = Mockito.mock(ListServicesResponse.class);
        var listTagsForResourceResult  = Mockito.mock(ListTagsForResourceResponse.class);

        doReturn(httpMetadata)
                .when(listServiceResult)
                .sdkHttpResponse();

        doReturn(httpMetadata)
                .when(listTagsForResourceResult)
                .sdkHttpResponse();

        doReturn(404)
                .when(httpMetadata)
                .statusCode();

        doReturn(servicesArns)
                .when(listServiceResult)
                .serviceArns();

        doReturn(listServiceResult)
                .when(amazonEcs)
                .listServices(any(ListServicesRequest.class));

        doReturn(listTagsForResourceResult)
                .when(amazonEcs)
                .listTagsForResource(any(ListTagsForResourceRequest.class));

        doReturn(new LinkedList<Tag>())
                .when(listTagsForResourceResult)
                .tags();

        assertThrows("Failed to throw on 404 error" , WorkerOrchestratorException.class,
                ()-> orchestrator.deleteAllWorkers());
    }


    @Test
    public void testAllDestroyWorkersThrowsOnFailureDuringThrow()  throws WorkerOrchestratorException, WorkerTimedWaitException {

        var servicesArns= new LinkedList<String>();
        servicesArns.add("arn:aws:ecs:us-west-2:839396675571:service/vantage-streams-dev-TDICA03040DEV01/sc-service");

        var listServiceResult = Mockito.mock(ListServicesResponse.class);
        var listTagsForResourceResult  = Mockito.mock(ListTagsForResourceResponse.class);


        doReturn(servicesArns)
                .when(listServiceResult)
                .serviceArns();

        doThrow(ServerException.class)
                .when(amazonEcs)
                .listServices(any(ListServicesRequest.class));

        doReturn(listTagsForResourceResult)
                .when(amazonEcs)
                .listTagsForResource(any(ListTagsForResourceRequest.class));

        assertThrows("Failed to throw on 404 error" , WorkerOrchestratorException.class,
                ()-> orchestrator.deleteAllWorkers());
    }

    @Test
    public void testAllDestroyWorkersThrowsOnFailureForGetTags()  throws WorkerOrchestratorException, WorkerTimedWaitException {

        var servicesArns= new LinkedList<String>();
        servicesArns.add("arn:aws:ecs:us-west-2:839396675571:service/vantage-streams-dev-TDICA03040DEV01/sc-service");

        var listServiceResult = Mockito.mock(ListServicesResponse.class);
        var listTagsForResourceResult  = Mockito.mock(ListTagsForResourceResponse.class);
        var httpMetadata  = Mockito.mock(SdkHttpResponse.class);


        doReturn(servicesArns)
                .when(listServiceResult)
                .serviceArns();

        doReturn(listServiceResult)
                .when(amazonEcs)
                .listServices(any(ListServicesRequest.class));

        doReturn(httpMetadata)
                .when(listServiceResult)
                .sdkHttpResponse();

        doReturn(httpMetadata)
                .when(listTagsForResourceResult)
                .sdkHttpResponse();

        doReturn(200)
                .when(httpMetadata)
                .statusCode();

        doThrow(ServerException.class)
                .when(amazonEcs)
                .listTagsForResource(any(ListTagsForResourceRequest.class));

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

        var httpMetadata = Mockito.mock(SdkHttpResponse.class);
        var listServiceResult = Mockito.mock(ListServicesResponse.class);
        var listTagsForResourceResult = Mockito.mock(ListTagsForResourceResponse.class);

        doReturn(httpMetadata)
                .when(listServiceResult)
                .sdkHttpResponse();

        doReturn(httpMetadata)
                .when(listTagsForResourceResult)
                .sdkHttpResponse();

        doReturn(200)
                .when(httpMetadata)
                .statusCode();

        doReturn(servicesArns)
                .when(listServiceResult)
                .serviceArns();

        doReturn(listServiceResult)
                .when(amazonEcs)
                .listServices(any(ListServicesRequest.class));

        doReturn(listTagsForResourceResult)
                .when(amazonEcs)
                .listTagsForResource(any(ListTagsForResourceRequest.class));

        var workerTagsWithMissingStreamIdTag = new LinkedList<Tag>();
        workerTagsWithMissingStreamIdTag.push(Tag.builder().key(AwsWorkerOrchestratorService.TYPE)
                .value(AwsWorkerOrchestratorService.IW_TASK).build());

        doReturn(workerTagsWithMissingStreamIdTag)
                .when(listTagsForResourceResult)
                .tags();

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
        SdkHttpResponse sdkHttpMetadata = Mockito.mock(SdkHttpResponse.class);
        StopTaskResponse stopTaskResult = (StopTaskResponse) StopTaskResponse.builder()
                        .sdkHttpResponse(sdkHttpMetadata)
                        .build();
        when(sdkHttpMetadata.statusCode()).thenReturn(HttpStatus.SC_OK);
        when(amazonEcs.stopTask(any(StopTaskRequest.class))).thenReturn(stopTaskResult);
        orchestrator.destroyWorkerInstance("dummy","dummySystemId");
        verify(amazonEcs,atLeast(1)).stopTask(any(StopTaskRequest.class));
    }

    @Test
    public void testDestroyWorkerInstance_FAIL() {
        SdkHttpResponse sdkHttpMetadata = Mockito.mock(SdkHttpResponse.class);
        StopTaskResponse stopTaskResult = (StopTaskResponse) StopTaskResponse.builder()
                .sdkHttpResponse(sdkHttpMetadata)
                .build();
        when(sdkHttpMetadata.statusCode()).thenReturn(HttpStatus.SC_CONFLICT);
        when(amazonEcs.stopTask(any(StopTaskRequest.class))).thenReturn(stopTaskResult);
        orchestrator.destroyWorkerInstance("dummy","dummySystemId");
        verify(amazonEcs,atLeast(1)).stopTask(any(StopTaskRequest.class));
    }

    @Test
    public void testDestroyWorkerInstance_Exception() {
        SdkHttpResponse sdkHttpMetadata = Mockito.mock(SdkHttpResponse.class);
        StopTaskResponse stopTaskResult = (StopTaskResponse) StopTaskResponse.builder()
                .sdkHttpResponse(sdkHttpMetadata)
                .build();
        when(sdkHttpMetadata.statusCode()).thenThrow(ServerException.class);
        when(amazonEcs.stopTask(any(StopTaskRequest.class))).thenReturn(stopTaskResult);
        orchestrator.destroyWorkerInstance("dummy","dummySystemId");
        verify(amazonEcs,atLeast(1)).stopTask(any(StopTaskRequest.class));
    }

    @Test
    void testServiceIsStillDeletedIfServiceNotActiveExceptionOccurs() throws WorkerOrchestratorException {
        Stream stream = Mockito.mock(Stream.class);
        when(stream.getId()).thenReturn("stream12345");
        when(idGenerator.generate()).thenReturn("abcd");

        UpdateServiceRequest updateServiceRequest = UpdateServiceRequest.builder()
                .cluster("")
                .desiredCount(0)
                .service(WORKER_PREFIX.concat("stream12345").concat("--abcd"))
                .build();
        when(amazonEcs.updateService(updateServiceRequest))
                .thenThrow(ServiceNotActiveException.class);

        SdkHttpResponse sdkHttpMetadata = Mockito.mock(SdkHttpResponse.class);
        DeleteServiceResponse result = Mockito.mock(DeleteServiceResponse.class);
        Service mockService = Mockito.mock(Service.class);
        DeregisterTaskDefinitionResponse taskDefinitionResult = Mockito.mock(DeregisterTaskDefinitionResponse.class);
        DescribeServicesResponse describeResult = mock(DescribeServicesResponse.class);
        Service service = mock(Service.class);
        List<Service> services = Arrays.asList(service);


        when(sdkHttpMetadata.statusCode()).thenReturn(HttpStatus.SC_OK);
        when(result.service()).thenReturn(mockService);
        when(result.sdkHttpResponse()).thenReturn(sdkHttpMetadata);
        when(mockService.taskDefinition()).thenReturn("taskDefinition");
        when(taskDefinitionResult.sdkHttpResponse()).thenReturn(sdkHttpMetadata);
        when(amazonEcs.deleteService(any(DeleteServiceRequest.class))).thenReturn(result);
        when(amazonEcs.describeServices(any(DescribeServicesRequest.class))).thenReturn(describeResult);
        when(describeResult.sdkHttpResponse()).thenReturn(sdkHttpMetadata);
        when(describeResult.services()).thenReturn(services);
        when(describeResult.services().get(0).status())
                .thenReturn("INACTIVE");

        StreamStatus status = Mockito.mock(StreamStatus.class);
        AtomicReference<StreamStatus.STATE> state = Mockito.mock(AtomicReference.class);
        when(stream.getStreamStatus()).thenReturn(status);
        when(status.getCurrentState()).thenReturn(state);

        orchestrator.destroyWorkers(stream);
        verify(amazonEcs)
                .deleteService(any(DeleteServiceRequest.class));
        verify(amazonEcs)
                .deregisterTaskDefinition(any(DeregisterTaskDefinitionRequest.class));
    }

    @Test
    void testServiceNotFoundExceptionWhenUpdatingServiceStopsGracefully() throws WorkerOrchestratorException {
        Stream stream = Mockito.mock(Stream.class);
        when(stream.getId()).thenReturn("notFound");
        when(idGenerator.generate()).thenReturn("abcd");

        UpdateServiceRequest updateServiceRequest = UpdateServiceRequest.builder().cluster("")
                .desiredCount(0).service("notFound").build();
        when(amazonEcs.updateService(any(UpdateServiceRequest.class))).thenThrow(ServiceNotFoundException.class);

        StreamStatus status = Mockito.mock(StreamStatus.class);
        AtomicReference<StreamStatus.STATE> state = Mockito.mock(AtomicReference.class);
        when(stream.getStreamStatus()).thenReturn(status);
        when(status.getCurrentState()).thenReturn(state);

        orchestrator.destroyWorkers(stream);

        DeleteServiceRequest deleteServiceRequest = DeleteServiceRequest.builder().service("notFound")
                .cluster("").force(true).build();
        verify(amazonEcs, times(0))
                .deleteService(deleteServiceRequest);
    }

    @Test
    void testServiceNotFoundExceptionWhenDeletingServiceStopsGracefully() {
        Stream stream = Mockito.mock(Stream.class);
        when(stream.getId()).thenReturn("doesNotExist");

        UpdateServiceRequest updateServiceRequest = UpdateServiceRequest.builder().cluster("")
                .desiredCount(0).service(WORKER_PREFIX.concat("doesNotExist")).build();
        UpdateServiceResponse updateServiceResult = Mockito.mock(UpdateServiceResponse.class);

        SdkHttpResponse sdkHttpMetadata = Mockito.mock(SdkHttpResponse.class);

        when(updateServiceResult.sdkHttpResponse()).thenReturn(sdkHttpMetadata);
        when(amazonEcs.updateService(updateServiceRequest)).thenReturn(updateServiceResult);

        when(sdkHttpMetadata.statusCode()).thenReturn(HttpStatus.SC_OK);

        DeleteServiceRequest deleteServiceRequest = DeleteServiceRequest.builder().service(
                        WORKER_PREFIX.concat("doesNotExist"))
                .cluster("").force(true).build();
        when(amazonEcs.deleteService(deleteServiceRequest))
                .thenThrow(ServiceNotFoundException.class);

        StreamStatus status = Mockito.mock(StreamStatus.class);
        AtomicReference<StreamStatus.STATE> state = Mockito.mock(AtomicReference.class);
        when(stream.getStreamStatus()).thenReturn(status);
        when(status.getCurrentState()).thenReturn(state);

        assertDoesNotThrow(() -> orchestrator.destroyWorkers(stream));
    }

    @Test
    void test_UpdateWorkers() throws WorkerTimedWaitException, WorkerOrchestratorException, StreamIdempotencyException {
        SdkHttpResponse sdkHttpMetadata = Mockito.mock(SdkHttpResponse.class);
        StopTaskResponse stopTaskResult = (StopTaskResponse) StopTaskResponse.builder()
                .sdkHttpResponse(sdkHttpMetadata)
                .build();
        when(sdkHttpMetadata.statusCode()).thenReturn(HttpStatus.SC_OK);
        when(amazonEcs.stopTask(any(StopTaskRequest.class))).thenReturn(stopTaskResult);

        Stream stream = Mockito.mock(Stream.class);

        when(stream.getId()).thenReturn("stream12345");
        when(idGenerator.generate()).thenReturn("abcd");

        UpdateServiceResponse updateServiceResult = Mockito.mock(UpdateServiceResponse.class);

        when(amazonEcs.updateService(any(UpdateServiceRequest.class))).thenReturn(updateServiceResult);
        SdkHttpResponse response = new SdkHttpResponse() {
            @Override
            public Optional<String> statusText() {
                return Optional.empty();
            }

            @Override
            public int statusCode() {
                return HttpStatus.SC_OK;
            }

            @Override
            public Map<String, List<String>> headers() {
                return null;
            }

            @Override
            public Builder toBuilder() {
                return null;
            }
        };
        when(updateServiceResult.sdkHttpResponse()).thenReturn(response);

        orchestrator.updateWorkers(stream,7);

        // should throw on bad status return
        response = new SdkHttpResponse() {
            @Override
            public Optional<String> statusText() {
                return Optional.empty();
            }

            @Override
            public int statusCode() {
                return HttpStatus.SC_BAD_REQUEST;   // <====== this is waht changed
            }

            @Override
            public Map<String, List<String>> headers() {
                return null;
            }

            @Override
            public Builder toBuilder() {
                return null;
            }
        };
        when(updateServiceResult.sdkHttpResponse()).thenReturn(response);

        assertThrows(WorkerOrchestratorException.class,
                () -> orchestrator.updateWorkers(stream,7));

        // catch ServerException -> return WorkerOrchestratorException
        doThrow(ServerException.class)
                .when(amazonEcs)
                .updateService(any(UpdateServiceRequest.class));

        when(sdkHttpMetadata.statusCode()).thenReturn(HttpStatus.SC_OK);
        assertThrows(WorkerOrchestratorException.class,
                () -> orchestrator.updateWorkers(stream,7));
    }
}
