package com.teradata.streams.sitecoordinator.services.impl;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.exceptions.CoordinatorManagerException;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamResource;
import com.teradata.streams.sitecoordinator.models.StreamStatus;
import com.teradata.streams.sitecoordinator.util.HttpUtil;
import io.micrometer.core.instrument.MeterRegistry;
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

    @Mock
    MeterRegistry meterRegistry;
    
    @InjectMocks
    CoordinatorManagerServiceImpl coordinatorManagerService;

    @Mock
    HttpUtil httpUtil;

    private static final String PRIVATE_IP_ADDRESS = "109.49.15.39";

    @BeforeEach
    public void setUp() {
        ReflectionTestUtils.setField(coordinatorManagerService, "httpUtil", httpUtil);
        ReflectionTestUtils.setField(coordinatorManagerService, "managementPlaneBaseUrl", "https://BaseUrl/");
        ReflectionTestUtils.setField(coordinatorManagerService, "stateUrl", "/status/");
        ReflectionTestUtils.setField(coordinatorManagerService, "metricsUrl", "/metrics/");
        ReflectionTestUtils.setField(coordinatorManagerService, "bootstrapUrl", "internal/api/v1/%s/actions");
        ReflectionTestUtils.setField(coordinatorManagerService, "siteId", "testSite");
        ReflectionTestUtils.setField(coordinatorManagerService, "objectMapper", new ObjectMapper());
    }

    @Test
    void testReportStreamStatus_streamStatusIsError_shouldUpdateStatusAndMessage() throws Exception {
        // SetUp
        Stream stream = getDummyStream();

        // Execute
        coordinatorManagerService.reportStreamStatus(stream);

        // Verify
        verify(httpUtil).updateState(anyString(), anyString());
    }
    
    @Test
    void testReportStreamStatus_failedDueToInterruptedException_shouldThrowCoordinatorManagerException() 
            throws URISyntaxException, IOException, InterruptedException {
        // SetUp
        Stream stream = getDummyStream();
        doThrow(InterruptedException.class).when(httpUtil).updateState(anyString(), anyString());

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
        verify(httpUtil).updateState(anyString(), anyString());
    }

    @Test
    void testReportStreamStats_sendoffsets()
            throws Exception {
        // SetUp
        Stream stream = getDummyStream();
        // Execute
        stream.getStreamStatus().updateLastCommittedOffsets("0","5789");
        // report status
        coordinatorManagerService.reportStreamOffsets(stream);
        // Verify
        verify(httpUtil, times(1)).postMessage(anyString(), anyString());
    }

    @Test
    void testUpdateOffset_failedDueToInterruptedException_shouldThrowCoordinatorManagerException()
            throws URISyntaxException, IOException, InterruptedException {
        // SetUp
        Stream stream = getDummyStream();
        doThrow(InterruptedException.class).when(httpUtil).postMessage(anyString(), anyString());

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
        var URI= "https://BaseUrl/internal/api/v1/sites/testSite/actions";

        String requestBody = "{\n" +
                "  \"action\": \"INIT\",\n" +
                "  \"parameters\" : {\n" +
                "\"site_coordinator_ip\" : \"109.49.15.39\"\n" +
                "}\n" + "}";
        ObjectMapper mockObjectMapper = mock(ObjectMapper.class);
        ReflectionTestUtils.setField(coordinatorManagerService, "objectMapper", mockObjectMapper );
        when(mockObjectMapper.writeValueAsString(any())).thenReturn(requestBody);
        coordinatorManagerService.bootstrapRequest(PRIVATE_IP_ADDRESS);

        verify(httpUtil, times(1))
            .postMessage(requestBody, URI);
    }

    @Test
    void testBootStrapRequestWhenSendingToSiteCordinatorFails() throws  CoordinatorManagerException, Exception {

        var e = new URISyntaxException("test", "123");
        doThrow(e)
            .when(httpUtil)
            .postMessage(anyString(), anyString());
        
         assertThrows(CoordinatorManagerException.class, ()-> {
            coordinatorManagerService.bootstrapRequest(PRIVATE_IP_ADDRESS);
         });            
     }
}
