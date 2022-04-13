package com.teradata.streams.sitecoordinator.services.impl;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.teradata.streams.sitecoordinator.ApplicationLauncher;
import com.teradata.streams.sitecoordinator.services.CoordinatorManagerService;
import com.teradata.streams.sitecoordinator.services.StartUpHandlerService;
import com.teradata.streams.sitecoordinator.services.WorkerOrchestratorService;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.TestPropertySource;

@ActiveProfiles("test")
@SpringBootTest(classes = ApplicationLauncher.class)
@TestPropertySource(properties = {
        "site-coordinator.stream.orchestrator=mock",
})
class StartUpHandlerServiceTest {

    private static final String PRIVATE_IP_ADDRESS = "109.49.15.39";

    @TestConfiguration
    public static class Config {
        @Bean
        @Primary
        public CoordinatorManagerService coordinatorManagerService() {
            return mock(CoordinatorManagerService.class);
        }
    }
    
    @Autowired
    StartUpHandlerService startUpHandlerService;

    @Autowired
    WorkerOrchestratorService workerOrchestratorService;

    @Autowired
    CoordinatorManagerService coordinatorManagerService;
    
    @BeforeEach
    void setup() {
        when(workerOrchestratorService.getPrivateIpAddress())
                .thenReturn(PRIVATE_IP_ADDRESS);
    }
    
    @Test
    void testBootStrapHappyPath() throws Exception {
        // Since StartUpHandlerService has an ApplicationEventListener we don't need to invoke bootstrap() 
        // manually, it'll automatically be invoked by Spring. Therefore, we just need to verify the mocks 
        // were called once. 
        verify(workerOrchestratorService, times(1))
            .deleteAllWorkers();
        verify(coordinatorManagerService, times(1))
            .bootstrapRequest(any());
    }

}
