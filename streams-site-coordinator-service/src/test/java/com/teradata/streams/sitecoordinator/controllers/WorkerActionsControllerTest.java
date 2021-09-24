package com.teradata.streams.sitecoordinator.controllers;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.teradata.streams.api.common.external.constants.StreamAuthorities;
import com.teradata.streams.sitecoordinator.ApplicationLauncher;
import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.models.IngestWorkerAction;
import com.teradata.streams.sitecoordinator.models.IngestWorkerConsumeAction;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamResource;
import com.teradata.streams.sitecoordinator.services.QGDataExportManager;
import com.teradata.streams.sitecoordinator.services.SiteManager;
import com.teradata.streams.sitecoordinator.services.WorkerManager;
import com.teradata.streams.sitecoordinator.services.impl.StreamManagerImpl;
import com.teradata.streams.sitecoordinator.utils.MockModels;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.InjectMocks;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.http.MediaType;
import org.springframework.security.test.context.support.WithMockUser;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.test.web.servlet.ResultActions;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@ActiveProfiles("test")
@SpringBootTest(classes = ApplicationLauncher.class)
@AutoConfigureMockMvc
public class WorkerActionsControllerTest {

    private static final String CONFIG_ENDPOINT = "/api/v1/streams/demostream/workers/worker0/config";

    @Autowired
    @InjectMocks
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
    }

    @Test
    @WithMockUser(authorities = StreamAuthorities.SERVICE)
    public void testGetStatus_success_shouldReturn200AndStreamStatusArray() throws Exception {
        Stream stream = MockModels.getInstance().getStreamWithPlan();
        siteManager.registerStream(stream);
        when(workerManager.fetchConfig(anyString(), anyString()))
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
}
