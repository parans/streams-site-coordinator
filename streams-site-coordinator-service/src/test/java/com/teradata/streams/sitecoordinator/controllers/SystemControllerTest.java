package com.teradata.streams.sitecoordinator.controllers;

import com.teradata.streams.api.common.external.constants.StreamAuthorities;
import com.teradata.streams.sitecoordinator.ApplicationLauncher;
import com.teradata.streams.sitecoordinator.exceptions.ResourceNotFoundException;
import com.teradata.streams.sitecoordinator.exceptions.ServiceException;
import com.teradata.streams.sitecoordinator.services.SystemMetadataService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.security.authentication.BadCredentialsException;
import org.springframework.security.test.context.support.WithMockUser;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.util.LinkedMultiValueMap;
import org.springframework.util.MultiValueMap;
import org.springframework.web.context.WebApplicationContext;

import java.util.ArrayList;
import java.util.List;

import static org.hamcrest.core.Is.is;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@ActiveProfiles("test")
@SpringBootTest(classes = ApplicationLauncher.class)
@AutoConfigureMockMvc
class SystemControllerTest {
    private static final String SYSTEMS_GET_TABLES_ENDPOINT = "/api/v1/systems/sql-engine/databases/%s/tables";
    private static final String SYSTEMS_GET_TOPICS_ENDPOINT = "/api/v1/systems/event-streaming-system/topics";
    private static final String SYSTEMS_GET_DATABASES_ENDPOINT = "/api/v1/systems/sql-engine/databases";

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private WebApplicationContext webApplicationContext;

    @MockBean
    private SystemMetadataService systemMetadataService;
    
    @BeforeEach
    void setup() {
        mockMvc = MockMvcBuilders.webAppContextSetup(webApplicationContext).build();
    }

    @Test
    @WithMockUser(authorities = StreamAuthorities.SERVICE)
    public void testGetTables_shouldReturnOk() throws Exception {
        //Setup
        String xAuthCredentialsHeader = "eyJ1c2VyIjoiZGJjIiwicGFzc3dvcmQiOiJkYmMifQ==";
        when(systemMetadataService.getSqleTables(any(), any(), any(), any())).thenReturn(new ArrayList<>());
        MultiValueMap<String, String> queryParams = new LinkedMultiValueMap<>();
        queryParams.add("server", "mock.ip");
        queryParams.add("port", "1089");

        String getTablesUrl = String.format(SYSTEMS_GET_TABLES_ENDPOINT, "test_database");
        MockHttpServletRequestBuilder requestBuilder = get(getTablesUrl)
                .header("X-Auth-Credentials", xAuthCredentialsHeader)
                .queryParams(queryParams)
                .contentType(MediaType.APPLICATION_JSON);

        //Execute and Verify
        mockMvc.perform(requestBuilder)
                .andExpect(status().isOk())
                .andReturn();
    }

    @Test
    @WithMockUser(authorities = StreamAuthorities.SERVICE)
    public void testGetTables_databaseDoesNotExist_shouldReturn404() throws Exception {
        //Setup
        String xAuthCredentialsHeader = "eyJ1c2VyIjoiZGJjIiwicGFzc3dvcmQiOiJkYmMifQ==";
        when(systemMetadataService.getSqleTables(any(), any(), any(), any())).thenThrow(ResourceNotFoundException.class);
        MultiValueMap<String, String> queryParams = new LinkedMultiValueMap<>();
        queryParams.add("server", "mock.ip");
        queryParams.add("port", "1089");

        String getTablesUrl = String.format(SYSTEMS_GET_TABLES_ENDPOINT, "test_database");
        MockHttpServletRequestBuilder requestBuilder = get(getTablesUrl)
                .header("X-Auth-Credentials", xAuthCredentialsHeader)
                .queryParams(queryParams)
                .contentType(MediaType.APPLICATION_JSON);

        //Execute and Verify
        mockMvc.perform(requestBuilder)
                .andExpect(status().isNotFound())
                .andReturn();
    }

    @Test
    @WithMockUser(authorities = StreamAuthorities.SERVICE)
    public void testGetTopics_kafkaSystem_shouldReturnOk() throws Exception {
        //Setup
        when(systemMetadataService.getTopics(any(), any())).thenReturn(getDummyListOfTopics());

        MockHttpServletRequestBuilder requestBuilder = get(SYSTEMS_GET_TOPICS_ENDPOINT)
                .headers(getDummyHeaders())
                .queryParams(getQueryParamsForGetTopicsKafkaSystem())
                .contentType(MediaType.APPLICATION_JSON);

        //Execute and Verify
        mockMvc.perform(requestBuilder)
                .andExpect(status().isOk())
                .andExpect(jsonPath("$").isArray())
                .andExpect(jsonPath("$[0]", is("topic1")))
                .andExpect(jsonPath("$[1]", is("topic2")))
                .andReturn();
    }

    @Test
    @WithMockUser(authorities = StreamAuthorities.SERVICE)
    public void testGetTopics_notKafkaSystem_shouldReturnOk() throws Exception {
        //Setup
        when(systemMetadataService.getTopics(any(), any())).thenThrow(new UnsupportedOperationException("not " +
                "supported"));
        MockHttpServletRequestBuilder requestBuilder = get(SYSTEMS_GET_TOPICS_ENDPOINT)
                .headers(getDummyHeaders())
                .param("bootstrap_servers", "kafka1.com:8081")
                .param("system_name", "kafka1")
                .param("type", "KINESIS");

        mockMvc.perform(requestBuilder)
                .andExpect(status().isBadRequest())
                .andReturn();
    }

    @Test
    @WithMockUser(authorities = StreamAuthorities.SERVICE)
    public void testGetTables_invalidXAuthHeader_shouldThrowAccessDenied() throws Exception {
        //Setup
        String xAuthCredentialsHeader = "eyJ1c2VyoiZGJjIiwicGFzc3dvcmQiOiJkYmMifQ==";
        MultiValueMap<String, String> queryParams = new LinkedMultiValueMap<>();
        queryParams.add("server", "mock.ip");
        queryParams.add("port", "1089");

        String getTablesUrl = String.format(SYSTEMS_GET_TABLES_ENDPOINT, "test_database");
        MockHttpServletRequestBuilder requestBuilder = get(getTablesUrl)
                .header("X-Auth-Credentials", xAuthCredentialsHeader)
                .queryParams(queryParams)
                .contentType(MediaType.APPLICATION_JSON);

        //Execute and Verify
        mockMvc.perform(requestBuilder)
                .andExpect(status().isUnauthorized())
                .andReturn();
    }

    private HttpHeaders getDummyHeaders() {
        HttpHeaders headers = new HttpHeaders();
        headers.add("X-Auth-Credentials", "Xzxv==");

        return headers;
    }

    private MultiValueMap<String, String> getQueryParamsForGetTopicsKafkaSystem() {

        MultiValueMap<String, String> queryParams = new LinkedMultiValueMap<>();
        queryParams.add("bootstrap_servers", "kafka1.com:8081");
        queryParams.add("system_name", "kafka1");
        queryParams.add("type", "KAFKA");

        return queryParams;
    }

    private MultiValueMap<String, String> getQueryParamsForGetTopicsKinesesSystem() {
        MultiValueMap<String, String> queryParams = new LinkedMultiValueMap<>();
        queryParams.add("bootstrap_servers", "kafka1.com:8081");
        queryParams.add("system_name", "kafka1");
        queryParams.add("type", "KINESIS");

        return queryParams;
    }

    private List<String> getDummyListOfTopics() {
        List<String> topics = new ArrayList<>();
        topics.add("topic1");
        topics.add("topic2");

        return topics;
    }

    @Test
    @WithMockUser(authorities = StreamAuthorities.SERVICE)
    public void testGetDatabases_success_shouldReturnOk() throws Exception {
        //Setup
        String xAuthCredentialsHeader = "eyJ1c2VyIjoiZGJjIiwicGFzc3dvcmQiOiJkYmMifQ==";
        when(systemMetadataService.getSqleDatabases(any())).thenReturn(new ArrayList<>());
        MultiValueMap<String, String> queryParams = new LinkedMultiValueMap<>();
        queryParams.add("server", "mock.ip");
        queryParams.add("port", "1089");

        String getDatabasesUrl = String.format(SYSTEMS_GET_DATABASES_ENDPOINT);
        MockHttpServletRequestBuilder requestBuilder = get(getDatabasesUrl)
                .header("X-Auth-Credentials", xAuthCredentialsHeader)
                .queryParams(queryParams)
                .contentType(MediaType.APPLICATION_JSON);

        //Execute and Verify
        mockMvc.perform(requestBuilder)
                .andExpect(status().isOk())
                .andReturn();
    }

    @Test
    @WithMockUser(authorities = StreamAuthorities.SERVICE)
    public void testGetDatabases_inValidAuthCredentialsHeader_shouldReturnUnauthorized() throws Exception {
        //Setup
        String xAuthCredentialsHeader = "ey";
        when(systemMetadataService.getSqleDatabases(any())).thenReturn(new ArrayList<>());
        MultiValueMap<String, String> queryParams = new LinkedMultiValueMap<>();
        queryParams.add("server", "mock.ip");
        queryParams.add("port", "1089");

        String getDatabasesUrl = String.format(SYSTEMS_GET_DATABASES_ENDPOINT);
        MockHttpServletRequestBuilder requestBuilder = get(getDatabasesUrl)
                .header("X-Auth-Credentials", xAuthCredentialsHeader)
                .queryParams(queryParams)
                .contentType(MediaType.APPLICATION_JSON);

        //Execute and Verify
        mockMvc.perform(requestBuilder)
                .andExpect(status().isUnauthorized())
                .andReturn();
    }

    @Test
    @WithMockUser(authorities = StreamAuthorities.SERVICE)
    public void testGetDatabases_serviceThrowsBadCredentialsException_shouldReturnUnauthorized() throws Exception {
        //Setup
        String xAuthCredentialsHeader = "eyJ1c2VyIjoiZGJjIiwicGFzc3dvcmQiOiJkYmMifQ==";
        when(systemMetadataService.getSqleDatabases(any())).thenThrow(BadCredentialsException.class);
        MultiValueMap<String, String> queryParams = new LinkedMultiValueMap<>();
        queryParams.add("server", "mock.ip");
        queryParams.add("port", "1089");

        String getDatabasesUrl = String.format(SYSTEMS_GET_DATABASES_ENDPOINT);
        MockHttpServletRequestBuilder requestBuilder = get(getDatabasesUrl)
                .header("X-Auth-Credentials", xAuthCredentialsHeader)
                .queryParams(queryParams)
                .contentType(MediaType.APPLICATION_JSON);

        //Execute and Verify
        mockMvc.perform(requestBuilder)
                .andExpect(status().isUnauthorized())
                .andReturn();
    }

    @Test
    @WithMockUser(authorities = StreamAuthorities.SERVICE)
    public void testGetDatabases_serviceThrowsServiceException_shouldReturnBadRequest() throws Exception {
        //Setup
        String xAuthCredentialsHeader = "eyJ1c2VyIjoiZGJjIiwicGFzc3dvcmQiOiJkYmMifQ==";
        when(systemMetadataService.getSqleDatabases(any())).thenThrow(ServiceException.class);
        MultiValueMap<String, String> queryParams = new LinkedMultiValueMap<>();
        queryParams.add("server", "mock.ip");
        queryParams.add("port", "108");

        String getDatabasesUrl = String.format(SYSTEMS_GET_DATABASES_ENDPOINT);
        MockHttpServletRequestBuilder requestBuilder = get(getDatabasesUrl)
                .header("X-Auth-Credentials", xAuthCredentialsHeader)
                .queryParams(queryParams)
                .contentType(MediaType.APPLICATION_JSON);

        //Execute and Verify
        mockMvc.perform(requestBuilder)
                .andExpect(status().isInternalServerError())
                .andReturn();
    }
}
