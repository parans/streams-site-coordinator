package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.exceptions.CoordinatorManagerException;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamResource;
import com.teradata.streams.sitecoordinator.models.StreamStatus;
import com.teradata.streams.sitecoordinator.util.HttpUtil;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.test.util.ReflectionTestUtils;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

import java.io.IOException;
import java.net.URISyntaxException;

@ExtendWith(MockitoExtension.class)
class CoordinatorManagerServiceImplTest {
    @InjectMocks
    CoordinatorManagerServiceImpl coordinatorManagerService;

    @Mock
    HttpUtil httpUtil;
    
    @BeforeEach
    public void setUp() {
        ReflectionTestUtils.setField(coordinatorManagerService, "httpUtil", httpUtil);
        ReflectionTestUtils.setField(coordinatorManagerService, "managementPlaneBaseUrl", "https://BaseUrl/");
        ReflectionTestUtils.setField(coordinatorManagerService, "stateUrl", "/status/");
        ReflectionTestUtils.setField(coordinatorManagerService, "metricsUrl", "/metrics/");
        ReflectionTestUtils.setField(coordinatorManagerService, "bootstrapUrl", "internal/api/v1/%s/init");
        ReflectionTestUtils.setField(coordinatorManagerService, "siteId", "testSite");
        ReflectionTestUtils.setField(coordinatorManagerService, "retries", 3);
    }

    @Test
    void testReportStreamStatus_streamStatusIsError_shouldUpdateStatusAndMessage() throws Exception {
        // SetUp
        Stream stream = getDummyStream();

        // Execute
        coordinatorManagerService.reportStreamStatus(stream);

        // Verify
        verify(httpUtil).updateState(anyString(), anyString(), anyInt());
    }
    
    @Test
    void testReportStreamStatus_failedDueToInterruptedException_shouldThrowCoordinatorManagerException() 
            throws URISyntaxException, IOException, InterruptedException {
        // SetUp
        Stream stream = getDummyStream();
        doThrow(InterruptedException.class).when(httpUtil).updateState(anyString(), anyString(), anyInt());

        // Execute
        assertThrows(CoordinatorManagerException.class, () -> coordinatorManagerService.reportStreamStatus(stream));
    }

    @Test
    void testReportStreamStatus_streamStatusIsStopped_shouldUpdateStatusAndMessage() throws Exception {
        // SetUp
        Stream stream = getDummyStream();
        stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.STOPPED);

        // Execute
        coordinatorManagerService.reportStreamStatus(stream);
        
        // Verify
        verify(httpUtil).updateState(anyString(), anyString(), anyInt());
    }

    @Test
    void testReportStreamStats_sendoffsets()
            throws Exception {
        // SetUp
        Stream stream = getDummyStream();
        // Execute
        stream.getStreamStatus().updateOffset("0","5789");
        // report status
        coordinatorManagerService.reportStreamOffsets(stream);
        // Verify
        verify(httpUtil, times(1)).postMessage(anyString(), anyString(), anyInt());
    }

    @Test
    void testUpdateOffset_failedDueToInterruptedException_shouldThrowCoordinatorManagerException()
            throws URISyntaxException, IOException, InterruptedException {
        // SetUp
        Stream stream = getDummyStream();
        doThrow(InterruptedException.class).when(httpUtil).postMessage(anyString(), anyString(), anyInt());

        // Execute
        assertThrows(CoordinatorManagerException.class, () -> coordinatorManagerService.reportStreamOffsets(stream));
    }

    private Stream getDummyStream() {
        StartStreamRequestDTO startStreamRequestDTO = new StartStreamRequestDTO();
        startStreamRequestDTO.setStreamId("stream_id_1");

        Stream stream = new StreamResource(startStreamRequestDTO);
        stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.ERROR);
        stream.getStreamStatus().setReason("Invalid configuration.");

        return stream;
    }

    @Test
    void testBootStrapRequestHappyPath() throws  CoordinatorManagerException, Exception {
        var URI= "https://BaseUrl/internal/api/v1/testSite/init";

        coordinatorManagerService.bootstrapRequest();

        verify(httpUtil, times(1))
            .postMessage("", URI);
    }

    @Test
    void testBootStrapRequestWhenSendingToSiteCordinatorFails() throws  CoordinatorManagerException, Exception {

        var e = new URISyntaxException("test", "123");
        doThrow(e)
            .when(httpUtil)
            .postMessage(anyString(), anyString());
        
         assertThrows(CoordinatorManagerException.class, ()-> {
            coordinatorManagerService.bootstrapRequest();
         });            
     }
}
