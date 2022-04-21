package com.teradata.streams.sitecoordinator.controllers;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.teradata.streams.api.common.external.constants.StreamAuthorities;
import com.teradata.streams.sitecoordinator.ApplicationLauncher;
import com.teradata.streams.sitecoordinator.dto.worker.ConsumeTaskStatusDTO;
import com.teradata.streams.sitecoordinator.dto.worker.TaskRequestDTO;
import com.teradata.streams.sitecoordinator.exceptions.StreamRuntimeError;
import com.teradata.streams.sitecoordinator.models.IngestWorkerConsumeAction;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.services.QGDataExportManager;
import com.teradata.streams.sitecoordinator.services.SiteManager;
import com.teradata.streams.sitecoordinator.services.WorkerManager;
import com.teradata.streams.sitecoordinator.services.impl.StreamManagerImpl;
import com.teradata.streams.sitecoordinator.utils.MockModels;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.http.MediaType;
import org.springframework.security.test.context.support.WithMockUser;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@ActiveProfiles("test")
@SpringBootTest(classes = ApplicationLauncher.class)
@AutoConfigureMockMvc
class WorkerActionsControllerTest {

    private static final String CONFIG_ENDPOINT = "/api/v1/streams/demostream/workers/worker0/config";
    private static final String ACTIONS_ENDPOINT = "/api/v1/streams/demostream/workers/worker0/actions";
    private static final String CONSUME_ENDPOINT = "/api/v1/streams/demostream/workers/worker0/tasks/task0/consume-results";
    
    @MockBean
    StreamManagerImpl streamManager;

    @Autowired
    SiteManager siteManager;

    @MockBean
    WorkerManager workerManager;

    @MockBean
    QGDataExportManager qgDataExportManager;

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private WebApplicationContext webApplicationContext;

    @Autowired
    private ObjectMapper objectMapper;

    @BeforeEach
    public void setup() {
        mockMvc = MockMvcBuilders.webAppContextSetup(webApplicationContext).build();
        siteManager.getStreams().forEach(stream -> siteManager.invalidateStreamAndWorkers(stream.getId()));
    }

    @Test
    @WithMockUser(authorities = StreamAuthorities.SERVICE)
    void testGetStatus_success_shouldReturn200AndStreamStatusArray() throws Exception {
        Stream stream = MockModels.getInstance().getStreamWithPlan();
        siteManager.registerStream(stream);
        when(workerManager.fetchConfig(any(Stream.class), anyString()))
                .thenReturn(IngestWorkerConsumeAction.from(stream, "worker0"));

        // Setup
        MockHttpServletRequestBuilder requestBuilder =
                MockMvcRequestBuilders.get(CONFIG_ENDPOINT)
                        .contentType(MediaType.APPLICATION_JSON);

        // Execute and Verify
         MvcResult res = mockMvc.perform(requestBuilder)
                .andExpect(status().isOk())
                 .andExpect(jsonPath("$.workerId").value("worker0"))
                 .andExpect(jsonPath("$.streamSourceConfig").isNotEmpty())
                 .andExpect(jsonPath("$.streamSourceConfig.topicName").doesNotExist())
                 .andReturn();
    }
    
    @Test
    @WithMockUser(authorities = StreamAuthorities.SERVICE)
    void testReportConsumeStatus_returnsOk() throws Exception {
        Stream stream = MockModels.getInstance().getStreamWithPlan();;
        siteManager.registerStream(stream);
        when(workerManager.reportStatus(any(), any()))
                .thenReturn(StreamRuntimeError.NO_ERROR);

        ConsumeTaskStatusDTO consumeTaskStatusDTO = new ConsumeTaskStatusDTO();
        consumeTaskStatusDTO.setTaskId("task0");
        consumeTaskStatusDTO.setStreamId(stream.getId());
        TaskRequestDTO taskRequestDTO = new TaskRequestDTO();
        taskRequestDTO.setConsumeTaskStatus(consumeTaskStatusDTO);
        taskRequestDTO.setIngestWorkerId("worker0");
        taskRequestDTO.setHost("host");
        String requestBody = objectMapper.writeValueAsString(taskRequestDTO);
        
        MockHttpServletRequestBuilder requestBuilder = 
                MockMvcRequestBuilders.post(ACTIONS_ENDPOINT)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(requestBody);
        
        mockMvc.perform(requestBuilder)
                .andExpect(status().isOk())
                .andReturn();
        // StreamManager is only called when there is an error
        verifyNoInteractions(streamManager);
    }
    
    @Test
    @WithMockUser(authorities = StreamAuthorities.SERVICE)
    void testReportConsumeStatus_withErrorConsume_returnsOk() throws Exception {
        Stream stream = MockModels.getInstance().getStreamWithPlan();;
        siteManager.registerStream(stream);
        when(workerManager.reportStatus(any(), any()))
                .thenReturn(StreamRuntimeError.CONSUME_ERROR);

        ConsumeTaskStatusDTO consumeTaskStatusDTO = new ConsumeTaskStatusDTO();
        consumeTaskStatusDTO.setTaskId("task0");
        consumeTaskStatusDTO.setStreamId(stream.getId());
        consumeTaskStatusDTO.setConsumeError("error");
        TaskRequestDTO taskRequestDTO = new TaskRequestDTO();
        taskRequestDTO.setConsumeTaskStatus(consumeTaskStatusDTO);
        taskRequestDTO.setIngestWorkerId("worker0");
        taskRequestDTO.setHost("host");
        String requestBody = objectMapper.writeValueAsString(taskRequestDTO);

        MockHttpServletRequestBuilder requestBuilder =
                MockMvcRequestBuilders.post(ACTIONS_ENDPOINT)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(requestBody);

        mockMvc.perform(requestBuilder)
                .andExpect(status().isOk())
                .andReturn();

        verify(streamManager)
                .handleStreamError(any(), eq(StreamRuntimeError.CONSUME_ERROR), eq("error"));
    }
}
