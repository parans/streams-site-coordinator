package com.teradata.streams.sitecoordinator.controllers;

import com.teradata.streams.api.common.external.constants.StreamAuthorities;
import com.teradata.streams.sitecoordinator.ApplicationLauncher;
import com.teradata.streams.sitecoordinator.advices.RestAuthenticationEntryPoint;
import com.teradata.streams.sitecoordinator.services.SystemMetadataService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.boot.test.mock.mockito.MockBeans;
import org.springframework.http.MediaType;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.security.test.context.support.WithMockUser;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;

import java.util.ArrayList;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@ActiveProfiles("test")
@SpringBootTest(classes = ApplicationLauncher.class)
@AutoConfigureMockMvc
class SystemControllerTest {
    private static final String SYSTEMS_GET_TABLES_ENDPOINT = "/api/v1/systems/sqle/databases/%s/tables";

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private WebApplicationContext webApplicationContext;

    @MockBean
    private SystemMetadataService systemMetadataService;

    @Test
    @WithMockUser(authorities = StreamAuthorities.SERVICE)
    public void testGetTables_shouldReturnOk() throws Exception {
        //Setup
        when(systemMetadataService.getSqleTables(any(), any())).thenReturn(new ArrayList<>());

        String getTablesUrl = String.format(SYSTEMS_GET_TABLES_ENDPOINT, "test_database");
        MockHttpServletRequestBuilder requestBuilder = get(getTablesUrl)
                .contentType(MediaType.APPLICATION_JSON);

        //Execute and Verify
        mockMvc.perform(requestBuilder)
                .andExpect(status().isOk())
                .andReturn();
    }

}
