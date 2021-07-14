package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.api.client.MetricClient;
import com.teradata.streams.api.common.internal.metrics.MetricEventDto;
import com.teradata.streams.api.common.internal.metrics.MetricEventType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

@ExtendWith(MockitoExtension.class)
public class MetricServiceImplTest {

    @Mock
    private MetricClient metricClient;

    @InjectMocks
    private MetricServiceImpl metricService;

    @BeforeEach
    public void setUp() {
        ReflectionTestUtils.setField(metricService, "metricClient", metricClient);
        ReflectionTestUtils.setField(metricService, "isManagementPlaneEnabled", true);
    }

    @Test
    public void testReportError_success() {
        // Setup
        MetricEventDto dummyMetricEventDto = getDummyMetricEventDto();

        // Execute
        metricService.postMetric(dummyMetricEventDto);

        // Verify
        verify(metricClient, times(1)).postMetric(any());
    }

    @Test
    public void testReportErrorManagementPlaneDisabled() {
        // Setup
        ReflectionTestUtils.setField(metricService, "isManagementPlaneEnabled", false);
        MetricEventDto dummyMetricEventDto = getDummyMetricEventDto();

        // Execute
        metricService.postMetric(dummyMetricEventDto);

        // Verify
        verify(metricClient, times(0)).postMetric(any());
    }

    @Test
    public void testGenerateMetricEventDto() {

        String streamId = UUID.randomUUID().toString();
        String workerId = UUID.randomUUID().toString();

        MetricEventDto metricEventDto =
                metricService.generateMetricEventDto(streamId, workerId,
                        getDummyMetricStatistics(MetricServiceImpl.RECORDS_READ_STATISTICS_KEY, 300));

        assertEquals(streamId, metricEventDto.getResourceId());
        assertEquals(MetricServiceImpl.DEFAULT_RESOURCE_TYPE, metricEventDto.getResourceType());
        assertEquals(MetricEventType.STREAM_STATS, metricEventDto.getType());
        assertEquals(MetricServiceImpl.WORKER_ID_TAG_KEY, metricEventDto.getTags().get(0).getKey());
        assertEquals(workerId, metricEventDto.getTags().get(0).getValue());
        assertEquals(MetricServiceImpl.RECORDS_READ_STATISTICS_KEY, metricEventDto.getStats().get(0).getKey());
        assertEquals(300, metricEventDto.getStats().get(0).getValue());
    }

    @Test
    public void testGenerateMetricEventDtoWithNoStatistics() {

        String streamId = UUID.randomUUID().toString();
        String workerId = UUID.randomUUID().toString();

        MetricEventDto metricEventDto =
                metricService.generateMetricEventDto(streamId, workerId, null);

        assertEquals(streamId, metricEventDto.getResourceId());
        assertEquals(MetricServiceImpl.DEFAULT_RESOURCE_TYPE, metricEventDto.getResourceType());
        assertEquals(MetricEventType.STREAM_STATS, metricEventDto.getType());
        assertEquals(MetricServiceImpl.WORKER_ID_TAG_KEY, metricEventDto.getTags().get(0).getKey());
        assertEquals(workerId, metricEventDto.getTags().get(0).getValue());
        assertTrue(metricEventDto.getStats().isEmpty());
    }

    @Test
    public void testGenerateMetricEventDtoWithoutWorkerId() {

        String streamId = UUID.randomUUID().toString();

        MetricEventDto metricEventDto =
                metricService.generateMetricEventDto(streamId, null,
                        getDummyMetricStatistics(MetricServiceImpl.INGESTED_COUNT_STATISTICS_KEY, 300));

        assertEquals(streamId, metricEventDto.getResourceId());
        assertEquals(MetricServiceImpl.DEFAULT_RESOURCE_TYPE, metricEventDto.getResourceType());
        assertEquals(MetricEventType.STREAM_STATS, metricEventDto.getType());
        assertTrue(metricEventDto.getTags().isEmpty());
        assertEquals(MetricServiceImpl.INGESTED_COUNT_STATISTICS_KEY, metricEventDto.getStats().get(0).getKey());
        assertEquals(300, metricEventDto.getStats().get(0).getValue());
    }

    @Test
    public void testGenerateMetricStatistic() {
        MetricEventDto.MetricStatistic statistic =
                metricService.generateMetricStatistic(MetricServiceImpl.INGESTED_COUNT_STATISTICS_KEY, 100);

        assertEquals(MetricServiceImpl.INGESTED_COUNT_STATISTICS_KEY, statistic.getKey());
        assertEquals(100, statistic.getValue());
    }

    private MetricEventDto getDummyMetricEventDto() {
        MetricEventDto metricEvent = new MetricEventDto();

        metricEvent.setResourceId(UUID.randomUUID().toString());
        metricEvent.setTimestamp(new Date().getTime());
        for (MetricEventDto.MetricTag metricTag: getDummyMetricTags()) {
            metricEvent.addTag(metricTag);
        }

        metricEvent.addStatistic(getDummyMetricStatistics(MetricServiceImpl.RECORDS_READ_STATISTICS_KEY, 300));
        metricEvent.addStatistic(getDummyMetricStatistics(MetricServiceImpl.ERROR_COUNT_STATISTICS_KEY, 15));
        metricEvent.addStatistic(getDummyMetricStatistics(MetricServiceImpl.INGESTED_COUNT_STATISTICS_KEY, 285));

        metricEvent.setType(MetricEventType.STREAM_STATS);

        return metricEvent;
    }

    private MetricEventDto.MetricStatistic getDummyMetricStatistics(String key, Object value) {
        MetricEventDto.MetricStatistic stat = new MetricEventDto.MetricStatistic();
        stat.setKey(key);
        stat.setValue(value);
        return stat;
    }

    private List<MetricEventDto.MetricTag> getDummyMetricTags() {
        MetricEventDto.MetricTag tag = new MetricEventDto.MetricTag();
        tag.setKey(MetricServiceImpl.WORKER_ID_TAG_KEY);
        tag.setValue("123");

        List<MetricEventDto.MetricTag> tags = new ArrayList<>();

        tags.add(tag);
        return tags;
    }
}
