package com.teradata.streams.sitecoordinator.advices;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.teradata.streams.api.common.external.constants.StreamAuthorities;
import com.teradata.streams.sitecoordinator.ApplicationLauncher;
import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StreamStatusDTO;
import com.teradata.streams.sitecoordinator.exceptions.DuplicateStreamActionRequestException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.exceptions.ResourceNotFoundException;
import com.teradata.streams.sitecoordinator.exceptions.UnsupportedOperationException;
import com.teradata.streams.sitecoordinator.services.ErrorAggregatorService;
import com.teradata.streams.sitecoordinator.services.MetricService;
import com.teradata.streams.sitecoordinator.services.StreamManager;
import com.teradata.streams.sitecoordinator.utils.MockModels;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.http.MediaType;
import org.springframework.security.access.AccessDeniedException;
import org.springframework.security.authentication.BadCredentialsException;
import org.springframework.security.test.context.support.WithMockUser;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;

import java.sql.SQLException;
import java.util.UUID;

import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@ActiveProfiles("test")
@SpringBootTest(classes = ApplicationLauncher.class)
@AutoConfigureMockMvc
class ExceptionAdvicesTest {

    public static final String METRIC_API_ENDPOINT = "/api/v1/streams/metrics";
    public static final String STOP_STREAM_API_ENDPOINT = "/api/v1/streams/{streamId}/stop";
    public static final String START_STREAM_API_ENDPOINT = "/api/v1/streams/start";

    @MockBean
    private MetricService metricService;

    @MockBean
    private ErrorAggregatorService errorAggregatorService;

    @MockBean
    private StreamManager streamManager;

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private WebApplicationContext webApplicationContext;

    @Autowired
    private ObjectMapper objectMapper;

    @BeforeEach
    public void setup() {
        mockMvc = MockMvcBuilders.webAppContextSetup(webApplicationContext).build();
    }
    
    @Test
    @WithMockUser(authorities = StreamAuthorities.SERVICE)
    void testResourceNotFoundExceptionResultsInNotFoundResponseEntity() throws Exception {
        // Just have the streamManager throw the exception we want to test
        doThrow(new ResourceNotFoundException(""))
                .when(streamManager)
                .stopStream("unknown");

        MockHttpServletRequestBuilder requestBuilder = MockMvcRequestBuilders
                .post(STOP_STREAM_API_ENDPOINT.replace("{streamId}", "unknown"));

        // Execute and Verify
        mockMvc.perform(requestBuilder)
                .andExpect(status().isNotFound())
                .andReturn();
    }
    
    @Test
    @WithMockUser(authorities = StreamAuthorities.SERVICE)
    void testUnsupportedOperationExceptionResultsInNotImplementedResponseEntity() throws Exception {
        // Just have the streamManager throw the exception we want to test
        doThrow(new UnsupportedOperationException(""))
                .when(streamManager)
                .stopStream("unsupported");

        MockHttpServletRequestBuilder requestBuilder = MockMvcRequestBuilders
                .post(STOP_STREAM_API_ENDPOINT.replace("{streamId}", "unsupported"));

        // Execute and Verify
        mockMvc.perform(requestBuilder)
                .andExpect(status().isNotImplemented())
                .andReturn();
    }

    @Test
    @WithMockUser(authorities = StreamAuthorities.SERVICE)
    void testDuplicateActionRequestExceptionResultsInSuccessResponseEntity() throws Exception {
        StartStreamRequestDTO dto = MockModels.getInstance().getValidStartStreamDTO();
        String request = objectMapper.writeValueAsString(dto);
        // Just have the streamManager throw the exception we want to test
        doThrow(new DuplicateStreamActionRequestException("", new StreamStatusDTO()))
                .when(streamManager)
                .startStream(any());

        MockHttpServletRequestBuilder requestBuilder = MockMvcRequestBuilders
                .post(START_STREAM_API_ENDPOINT)
                .contentType(MediaType.APPLICATION_JSON)
                .content(request);

        // Execute and Verify
        mockMvc.perform(requestBuilder)
                .andExpect(status().isOk())
                .andReturn();
    }

    @Test
    @WithMockUser(authorities = StreamAuthorities.SERVICE)
    void testInvalidConfigExceptionResultsInErrorResponseEntity() throws Exception {
        StartStreamRequestDTO dto = MockModels.getInstance().getValidStartStreamDTO();
        String request = objectMapper.writeValueAsString(dto);
        // Just have the streamManager throw the exception we want to test
        doThrow(new InvalidConfigException(""))
                .when(streamManager)
                .stopStream(any());

        MockHttpServletRequestBuilder requestBuilder = MockMvcRequestBuilders
                .post(STOP_STREAM_API_ENDPOINT.replace("{streamId}", UUID.randomUUID().toString()))
                .contentType(MediaType.APPLICATION_JSON)
                .content(request);

        // Execute and Verify
        mockMvc.perform(requestBuilder)
                .andExpect(status().isBadRequest())
                .andReturn();
    }

    @Test
    @WithMockUser(authorities = StreamAuthorities.SERVICE)
    void testSQLExceptionResultsInBadRequestErrorResponseEntity() throws Exception {
        StartStreamRequestDTO dto = MockModels.getInstance().getValidStartStreamDTO();
        String request = objectMapper.writeValueAsString(dto);
        // Just have the streamManager throw the exception we want to test
        doAnswer(answer -> {
            throw new SQLException();
        }).when(streamManager)
                .startStream(any());

        MockHttpServletRequestBuilder requestBuilder = MockMvcRequestBuilders
                .post(START_STREAM_API_ENDPOINT)
                .contentType(MediaType.APPLICATION_JSON)
                .content(request);

        // Execute and Verify
        mockMvc.perform(requestBuilder)
                .andExpect(status().isBadRequest())
                .andReturn();
    }

    @Test
    @WithMockUser(authorities = StreamAuthorities.SERVICE)
    void testBadCredentialsExceptionResultsInUnauthorizedErrorResponseEntity() throws Exception {
        StartStreamRequestDTO dto = MockModels.getInstance().getValidStartStreamDTO();
        String request = objectMapper.writeValueAsString(dto);
        // Just have the streamManager throw the exception we want to test
        doThrow(new BadCredentialsException(""))
                .when(streamManager)
                .startStream(any());

        MockHttpServletRequestBuilder requestBuilder = MockMvcRequestBuilders
                .post(START_STREAM_API_ENDPOINT)
                .contentType(MediaType.APPLICATION_JSON)
                .content(request);

        // Execute and Verify
        mockMvc.perform(requestBuilder)
                .andExpect(status().isUnauthorized())
                .andReturn();
    }

    @Test
    @WithMockUser(authorities = StreamAuthorities.SERVICE)
    void testAccessDeniedExceptionResultsInUnauthorizedErrorResponseEntity() throws Exception {
        StartStreamRequestDTO dto = MockModels.getInstance().getValidStartStreamDTO();
        String request = objectMapper.writeValueAsString(dto);
        // Just have the streamManager throw the exception we want to test
        doThrow(new AccessDeniedException(""))
                .when(streamManager)
                .startStream(any());

        MockHttpServletRequestBuilder requestBuilder = MockMvcRequestBuilders
                .post(START_STREAM_API_ENDPOINT)
                .contentType(MediaType.APPLICATION_JSON)
                .content(request);

        // Execute and Verify
        mockMvc.perform(requestBuilder)
                .andExpect(status().isForbidden())
                .andReturn();
    }

}
