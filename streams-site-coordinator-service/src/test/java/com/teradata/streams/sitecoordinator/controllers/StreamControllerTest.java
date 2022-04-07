package com.teradata.streams.sitecoordinator.controllers;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.teradata.streams.api.common.external.constants.StreamAuthorities;
import com.teradata.streams.api.common.internal.metrics.MetricEventDto;
import com.teradata.streams.api.common.internal.metrics.MetricEventType;
import com.teradata.streams.sitecoordinator.ApplicationLauncher;
import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StreamConfigChangeRequestDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StreamingConfigDTO;
import com.teradata.streams.sitecoordinator.exceptions.InvalidRequestException;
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
import org.springframework.security.test.context.support.WithMockUser;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;

import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.List;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@ActiveProfiles("test")
@SpringBootTest(classes = ApplicationLauncher.class)
@AutoConfigureMockMvc
class StreamControllerTest {
    public static final String METRIC_API_ENDPOINT = "/api/v1/streams/metrics";
    public static final String GET_STREAM_STATUS_ENDPOINT = "/api/v1/streams/status";
    public static final String STOP_STREAM_API_ENDPOINT = "/api/v1/streams/{streamId}/stop";
    public static final String START_STREAM_API_ENDPOINT = "/api/v1/streams/start";
    public static final String CONFIGURE_API_ENDPOINT = "/api/v1/streams/configure";
    public static final String PERFDATA_API_ENDPOINT = "/api/v1/streams/perfdata";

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
    public void testGetStatus_success_shouldReturn200AndStreamStatusArray() throws Exception {
        // Setup
        MockHttpServletRequestBuilder requestBuilder =
                MockMvcRequestBuilders.get(GET_STREAM_STATUS_ENDPOINT)
                        .contentType(MediaType.APPLICATION_JSON);

        // Execute and Verify
        mockMvc.perform(requestBuilder)
                .andExpect(status().isOk())
                .andExpect(content().string("[]"))
                .andReturn();
    }

    @Test
    void testReportMetric_success_shouldReturn200() throws Exception {
        // Setup
        MetricEventDto dummyMetricEventDto = getDummyMetricEventDto();
        String requestBody = objectMapper.writeValueAsString(dummyMetricEventDto);


        MockHttpServletRequestBuilder requestBuilder =
                MockMvcRequestBuilders.post(METRIC_API_ENDPOINT)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(requestBody);

        // Execute and Verify
        mockMvc.perform(requestBuilder)
                .andExpect(status().isOk())
                .andReturn();
    }

    @Test
    void testReportMetric_serviceThrowsInvalidRequestException_shouldReturnBadRequest() throws Exception {
        // Setup
        MetricEventDto dummyMetricEventDto = getDummyMetricEventDto();
        String requestBody = objectMapper.writeValueAsString(dummyMetricEventDto);

        doThrow(InvalidRequestException.class).when(metricService).postMetric(any());

        MockHttpServletRequestBuilder requestBuilder =
                MockMvcRequestBuilders.post(METRIC_API_ENDPOINT)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(requestBody);

        // Execute and Verify
        mockMvc.perform(requestBuilder)
                .andExpect(status().isBadRequest())
                .andReturn();
    }
    
    @Test
    @WithMockUser(authorities = StreamAuthorities.SERVICE)
    void testStopStreamUsesStreamStatusAsStopped() throws Exception {
        MockHttpServletRequestBuilder requestBuilder =
                MockMvcRequestBuilders.post(STOP_STREAM_API_ENDPOINT.replace("{streamId}", "stream123"));

        // Execute and Verify
        mockMvc.perform(requestBuilder)
                .andExpect(status().isNoContent())
                .andReturn();
        
        verify(streamManager)
                .stopStream("stream123");
    }

    @Test
    @WithMockUser(authorities = StreamAuthorities.SERVICE)
    void testStartKafkaStreamCallsStreamManagerAndReturns202_OnValidStream() throws Exception {
        StartStreamRequestDTO validStream = MockModels.getInstance().getValidStartStreamDTO();

        String requestBody = objectMapper.writeValueAsString(validStream);
        MockHttpServletRequestBuilder requestBuilder = MockMvcRequestBuilders
                .post(START_STREAM_API_ENDPOINT)
                .contentType(MediaType.APPLICATION_JSON)
                .content(requestBody);

        mockMvc.perform(requestBuilder)
                .andExpect(status().isAccepted())
                .andReturn();

        verify(streamManager)
                .startStream(any());
    }

    @Test
    @WithMockUser(authorities = StreamAuthorities.SERVICE)
    void testStartKinesisStreamCallsStreamManagerAndReturns202_OnValidStream() throws Exception {
        StartStreamRequestDTO validStream = MockModels.getInstance().getValidStartStreamKinesisDTO();

        String requestBody = objectMapper.writeValueAsString(validStream);
        MockHttpServletRequestBuilder requestBuilder = MockMvcRequestBuilders
                .post(START_STREAM_API_ENDPOINT)
                .contentType(MediaType.APPLICATION_JSON)
                .content(requestBody);

        mockMvc.perform(requestBuilder)
                .andExpect(status().isAccepted())
                .andReturn();

        verify(streamManager)
                .startStream(any());
    }

    @Test
    @WithMockUser(authorities = StreamAuthorities.SERVICE)
    void testStartKinesisStreamAndReturns400_OnMissingKinesisConnectionConfig() throws Exception {
        StartStreamRequestDTO payload = MockModels.getInstance().getValidStartStreamKinesisDTO();
        payload.setKinesisConnectionConfig(null);

        String requestBody = objectMapper.writeValueAsString(payload);
        MockHttpServletRequestBuilder requestBuilder = MockMvcRequestBuilders
                .post(START_STREAM_API_ENDPOINT)
                .contentType(MediaType.APPLICATION_JSON)
                .content(requestBody);

        mockMvc.perform(requestBuilder)
                .andExpect(status().isBadRequest())
                .andReturn();

        verify(streamManager, times(0))
                .startStream(any());
    }

    @Test
    @WithMockUser(authorities = StreamAuthorities.SERVICE)
    void testStartKinesisAndReturns400_OnMissingRoleArnInKinesisConnectionConfig() throws Exception {
        StartStreamRequestDTO payload = MockModels.getInstance().getValidStartStreamKinesisDTO();
        payload.getKinesisConnectionConfig().setRoleArn("");

        String requestBody = objectMapper.writeValueAsString(payload);
        MockHttpServletRequestBuilder requestBuilder = MockMvcRequestBuilders
                .post(START_STREAM_API_ENDPOINT)
                .contentType(MediaType.APPLICATION_JSON)
                .content(requestBody);

        mockMvc.perform(requestBuilder)
                .andExpect(status().isBadRequest())
                .andReturn();

        verify(streamManager, times(0))
                .startStream(any());
    }

    @Test
    @WithMockUser(authorities = StreamAuthorities.SERVICE)
    void testStartKinesisAndReturns400_OnMissingRegionInKinesisConnectionConfig() throws Exception {
        StartStreamRequestDTO payload = MockModels.getInstance().getValidStartStreamKinesisDTO();
        payload.getKinesisConnectionConfig().setRegion(null);

        String requestBody = objectMapper.writeValueAsString(payload);
        MockHttpServletRequestBuilder requestBuilder = MockMvcRequestBuilders
                .post(START_STREAM_API_ENDPOINT)
                .contentType(MediaType.APPLICATION_JSON)
                .content(requestBody);

        mockMvc.perform(requestBuilder)
                .andExpect(status().isBadRequest())
                .andReturn();

        verify(streamManager, times(0))
                .startStream(any());
    }


    @Test
    @WithMockUser(authorities = StreamAuthorities.SERVICE)
    void testStartKinesisAndReturns400_OnMissingKinesisConsumerConfig() throws Exception {
        StartStreamRequestDTO payload = MockModels.getInstance().getValidStartStreamKinesisDTO();
        payload.setKinesisConsumerConfig(null);

        String requestBody = objectMapper.writeValueAsString(payload);
        MockHttpServletRequestBuilder requestBuilder = MockMvcRequestBuilders
                .post(START_STREAM_API_ENDPOINT)
                .contentType(MediaType.APPLICATION_JSON)
                .content(requestBody);

        mockMvc.perform(requestBuilder)
                .andExpect(status().isBadRequest())
                .andReturn();

        verify(streamManager, times(0))
                .startStream(any());
    }

    @Test
    @WithMockUser(authorities = StreamAuthorities.SERVICE)
    void testStartKinesisAndReturns400_OnMissingStreamNameInKinesisConsumerConfig() throws Exception {
        StartStreamRequestDTO payload = MockModels.getInstance().getValidStartStreamKinesisDTO();
        payload.getKinesisConsumerConfig().setStreamName("");

        String requestBody = objectMapper.writeValueAsString(payload);
        MockHttpServletRequestBuilder requestBuilder = MockMvcRequestBuilders
                .post(START_STREAM_API_ENDPOINT)
                .contentType(MediaType.APPLICATION_JSON)
                .content(requestBody);

        mockMvc.perform(requestBuilder)
                .andExpect(status().isBadRequest())
                .andReturn();

        verify(streamManager, times(0))
                .startStream(any());
    }

    @Test
    @WithMockUser(authorities = StreamAuthorities.SERVICE)
    void testStartKinesisAndReturns400_OnMissingShardIteratorTypeInKinesisConsumerConfig() throws Exception {
        StartStreamRequestDTO payload = MockModels.getInstance().getValidStartStreamKinesisDTO();
        payload.getKinesisConsumerConfig().setShardIteratorType(null);

        String requestBody = objectMapper.writeValueAsString(payload);
        MockHttpServletRequestBuilder requestBuilder = MockMvcRequestBuilders
                .post(START_STREAM_API_ENDPOINT)
                .contentType(MediaType.APPLICATION_JSON)
                .content(requestBody);

        mockMvc.perform(requestBuilder)
                .andExpect(status().isBadRequest())
                .andReturn();

        verify(streamManager, times(0))
                .startStream(any());
    }

    private MetricEventDto getDummyMetricEventDto() {
        MetricEventDto metricEvent = new MetricEventDto();

        metricEvent.setResourceId("abcde-1234");
        metricEvent.setSiteId("TEST123");
        metricEvent.setResourceType("Stream");
        metricEvent.setTimestamp(new Date().getTime());
        for (MetricEventDto.MetricTag metricTag : getDummyMetricTags()) {
            metricEvent.addTag(metricTag);
        }

        for (MetricEventDto.MetricStatistic metricStatistic : getDummyMetricStatistics()) {
            metricEvent.addStatistic(metricStatistic);
        }

        metricEvent.setType(MetricEventType.STREAM_STATS);

        return metricEvent;
    }

    private List<MetricEventDto.MetricStatistic> getDummyMetricStatistics() {
        MetricEventDto.MetricStatistic stat1 = new MetricEventDto.MetricStatistic();
        stat1.setKey("Records_Read");
        stat1.setValue(300L);

        MetricEventDto.MetricStatistic stat2 = new MetricEventDto.MetricStatistic();
        stat2.setKey("Records_MissingValue");
        stat2.setValue(15);

        List<MetricEventDto.MetricStatistic> stats = new ArrayList<>();
        stats.add(stat1);
        stats.add(stat2);

        return stats;
    }

    private List<MetricEventDto.MetricTag> getDummyMetricTags() {
        MetricEventDto.MetricTag tag = new MetricEventDto.MetricTag();
        tag.setKey("workerId");
        tag.setValue("123");

        MetricEventDto.MetricTag tag1 = new MetricEventDto.MetricTag();
        tag1.setKey("partitionId");
        tag1.setValue("2");

        List<MetricEventDto.MetricTag> tags = new ArrayList<>();

        tags.add(tag1);
        tags.add(tag);
        return tags;
    }

    private StreamingConfigDTO getDummyStreamingConfigDTO() {
        StreamingConfigDTO dto = new StreamingConfigDTO();
        dto.setScalerID("aaa");
        dto.setConfiguration("bbb");
        dto.setTracker("ccc");

        HashMap<String, StreamConfigChangeRequestDTO> streams = new HashMap<>();

        StreamConfigChangeRequestDTO one = new StreamConfigChangeRequestDTO();
        one.setStreamId("1234-5678-90ab-cdrf");
        one.setOperation(StreamConfigChangeRequestDTO.ConfigChangeType.SCALE_OUT);
        one.setVersion("1234.xxx");
        one.setTarget(12);
        one.setReason("just testing");
        streams.put("1234-5678-90ab-cdrf", one);
        dto.setStreams(streams);

        return dto;
    }

    @Test
    void testConfigure_success_shouldReturn200() throws Exception {
        // Setup
        StreamingConfigDTO dummy = getDummyStreamingConfigDTO();
        String requestBody = objectMapper.writeValueAsString(dummy);

        MockHttpServletRequestBuilder requestBuilder =
                MockMvcRequestBuilders.post(CONFIGURE_API_ENDPOINT)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(requestBody);

        // Execute and Verify
        mockMvc.perform(requestBuilder)
                .andExpect(status().isOk())
                .andReturn();
    }

    //
    @Test
    void testGetPerfData() throws Exception {
        // Setup
        MockHttpServletRequestBuilder requestBuilder =
                MockMvcRequestBuilders.get(PERFDATA_API_ENDPOINT)
                        .contentType(MediaType.APPLICATION_JSON);

        // Execute and Verify
        mockMvc.perform(requestBuilder)
                .andExpect(status().isOk())
        //      .andExpect(content().string("[]"))
                .andReturn();
    }
}
