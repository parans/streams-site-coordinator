package com.teradata.streams.sitecoordinator.services.impl;

import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import com.teradata.streams.sitecoordinator.services.CoordinatorManagerService;
import com.teradata.streams.sitecoordinator.services.StartUpHandlerService;
import com.teradata.streams.sitecoordinator.services.WorkerOrchestratorService;

import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;

@RunWith(MockitoJUnitRunner.class)
public class StartUpHandlerServiceTest {

    @InjectMocks
    StartUpHandlerService startUpHandlerService;

    @Mock
    WorkerOrchestratorService workerOrchestratorService;

    @Mock
    CoordinatorManagerService coordinatorManagerService;

    private static final String PRIVATE_IP_ADDRESS = "109.49.15.39";

    @Test
    public void testBootStrapHappyPath() throws Exception{

        doNothing()
            .when(workerOrchestratorService)
            .deleteAllWorkers();
        doNothing()
            .when(coordinatorManagerService)
            .bootstrapRequest(PRIVATE_IP_ADDRESS);

        startUpHandlerService.bootstrap();

        verify(workerOrchestratorService, times(1))
            .deleteAllWorkers();
        verify(coordinatorManagerService, times(1))
            .bootstrapRequest(PRIVATE_IP_ADDRESS);
    }    
}
