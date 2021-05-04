package com.teradata.streams.sitecoordinator.services.impl;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;

import java.util.LinkedList;
import java.util.List;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.runner.RunWith;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.junit4.SpringJUnit4ClassRunner;

import com.amazonaws.http.SdkHttpMetadata;
import com.amazonaws.services.ecs.AmazonECS;
import com.amazonaws.services.ecs.model.CreateServiceRequest;
import com.amazonaws.services.ecs.model.CreateServiceResult;
import com.amazonaws.services.ecs.model.DeleteServiceRequest;
import com.amazonaws.services.ecs.model.DeleteServiceResult;
import com.amazonaws.services.ecs.model.DeregisterTaskDefinitionRequest;
import com.amazonaws.services.ecs.model.DeregisterTaskDefinitionResult;
import com.amazonaws.services.ecs.model.ListTasksRequest;
import com.amazonaws.services.ecs.model.ListTasksResult;
import com.amazonaws.services.ecs.model.RegisterTaskDefinitionRequest;
import com.amazonaws.services.ecs.model.RegisterTaskDefinitionResult;
import com.amazonaws.services.ecs.model.Service;
import com.amazonaws.services.ecs.model.TaskDefinition;
import com.amazonaws.services.ecs.model.UpdateServiceRequest;
import com.amazonaws.services.ecs.model.UpdateServiceResult;
import com.teradata.streams.sitecoordinator.ApplicationLauncher;
import com.teradata.streams.sitecoordinator.exceptions.WorkerOrchestratorException;
import com.teradata.streams.sitecoordinator.exceptions.WorkerTimedWaitException;
import com.teradata.streams.sitecoordinator.models.DefaultStreamAllocationStrategy;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamAllocationPlan;
import com.teradata.streams.sitecoordinator.models.StreamStatus;

import static org.mockito.Mockito.*;

@ActiveProfiles("test")
@RunWith(SpringJUnit4ClassRunner.class)
@SpringBootTest(classes = ApplicationLauncher.class, properties = { "site-coordinator.stream.orchestrator.platform=dummy" })
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
public class AwsWorkerOrchestratorServiceTest {

    private static AmazonECS amazonEcs = Mockito.mock(AmazonECS.class);
    
    private Stream stream;
    
    @TestConfiguration
    public static class AwsOrchestratorTestConfig {
        
        @Bean("awsTestOrchestratorService")
        public AwsWorkerOrchestratorService orchestrator() {
            return new AwsWorkerOrchestratorService(amazonEcs);
        }
    }
    
    @Autowired
    private AwsWorkerOrchestratorService orchestrator;

    @BeforeEach
    public void setUp() {
       stream = mock(Stream.class);
    }

    @Test
    public void testSpawnWorkers() throws WorkerOrchestratorException, WorkerTimedWaitException {
        
        SdkHttpMetadata httpMetadata = Mockito.mock(SdkHttpMetadata.class);
        TaskDefinition taskDef = Mockito.mock(TaskDefinition.class);
        Service service = Mockito.mock(Service.class);
        StreamStatus internalStatus = new StreamStatus();
        StreamAllocationPlan streamAllocationPlan = new StreamAllocationPlan("demostream", 1, 1, 
                new DefaultStreamAllocationStrategy(1));
        RegisterTaskDefinitionResult taskDefResult = mock(RegisterTaskDefinitionResult.class);
        CreateServiceResult createServiceResult = mock(CreateServiceResult.class);
        ListTasksResult listTasksResult = mock(ListTasksResult.class);
        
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
        
        orchestrator.spawnWorkers(stream);
        
        assertEquals(StreamStatus.STATE.CREATED, internalStatus.getCurrentState().get());
    }
    
    @Test
    public void testDestroyWorkers() throws WorkerOrchestratorException, WorkerTimedWaitException {
        SdkHttpMetadata httpMetadata = Mockito.mock(SdkHttpMetadata.class);
        StreamStatus internalStatus = new StreamStatus();
        UpdateServiceResult updateServiceResult = mock(UpdateServiceResult.class);
        DeleteServiceResult deleteServiceResult = mock(DeleteServiceResult.class);
        DeregisterTaskDefinitionResult deregisterTaskDefinitionResult = mock(DeregisterTaskDefinitionResult.class);
        Service service = mock(Service.class);
        ListTasksResult listTasksResult = mock(ListTasksResult.class);
        StreamAllocationPlan streamAllocationPlan = new StreamAllocationPlan("demostream", 1, 1, 
                new DefaultStreamAllocationStrategy(1));
        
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
}
