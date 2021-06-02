package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.api.client.MetricClient;
import com.teradata.streams.api.client.exceptions.InvalidInputException;
import com.teradata.streams.api.common.internal.metrics.MetricEventDto;
import com.teradata.streams.api.common.internal.metrics.MetricEventType;
import com.teradata.streams.sitecoordinator.dto.worker.ConsumeTaskStatusDTO;
import com.teradata.streams.sitecoordinator.exceptions.InvalidRequestException;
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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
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
    public void testReportError_success() throws InvalidInputException {
        // Setup
        MetricEventDto dummyMetricEventDto = getDummyMetricEventDto();

        // Execute
        metricService.postMetric(dummyMetricEventDto);

        // Verify
        verify(metricClient, times(1)).postMetric(any());
    }

    @Test
    public void testReportError_clientThrowsInvalidInputException_shouldReturnInvalidRequestException()
            throws InvalidInputException {
        // Setup
        MetricEventDto dummyMetricEventDto = getDummyMetricEventDto();
        doThrow(InvalidInputException.class).when(metricClient).postMetric(eq(dummyMetricEventDto));

        // Execute & Verify
        assertThrows(InvalidRequestException.class,
                () -> metricService.postMetric(dummyMetricEventDto));
    }

    @Test
    public void testGenerateMetricEventDto() {

        String streamId = UUID.randomUUID().toString();
        String workerId = UUID.randomUUID().toString();

        ConsumeTaskStatusDTO dto = new ConsumeTaskStatusDTO();
        dto.setStreamId(streamId);
        dto.setConsumeStatus(ConsumeTaskStatusDTO.Status.CURRENT);
        dto.setIngestReadyCount(40);
        dto.setErrorCount(0);

        MetricEventDto metricEventDto =
                metricService.generateErrorMetricEventDto(dto, workerId);

        assertEquals(streamId, metricEventDto.getResourceId());
        assertEquals(MetricServiceImpl.DEFAULT_RESOURCE_TYPE, metricEventDto.getResourceType());
        assertEquals(MetricEventType.STREAM_STATS, metricEventDto.getType());
        assertEquals(MetricServiceImpl.WORKER_ID_TAG_KEY, metricEventDto.getTags().get(0).getKey());
        assertEquals(workerId, metricEventDto.getTags().get(0).getValue());
        assertEquals(MetricServiceImpl.RECORDS_READ_STATISTICS_KEY, metricEventDto.getStats().get(0).getKey());
        assertEquals(dto.getIngestReadyCount() + dto.getErrorCount(), metricEventDto.getStats().get(0).getValue());
        assertEquals(MetricServiceImpl.ERROR_COUNT_STATISTICS_KEY, metricEventDto.getStats().get(1).getKey());
        assertEquals(dto.getErrorCount(), metricEventDto.getStats().get(1).getValue());
    }

    private MetricEventDto getDummyMetricEventDto() {
        MetricEventDto metricEvent = new MetricEventDto();

        metricEvent.setResourceId(UUID.randomUUID().toString());
        metricEvent.setTimestamp(new Date().getTime());
        for (MetricEventDto.MetricTag metricTag: getDummyMetricTags()) {
            metricEvent.addTag(metricTag);
        }

        for (MetricEventDto.MetricStatistic metricStatistic: getDummyMetricStatistics()) {
            metricEvent.addStatistic(metricStatistic);
        }

        metricEvent.setType(MetricEventType.STREAM_STATS);

        return metricEvent;
    }

    private List<MetricEventDto.MetricStatistic> getDummyMetricStatistics() {
        MetricEventDto.MetricStatistic stat1 = new MetricEventDto.MetricStatistic();
        stat1.setKey(MetricServiceImpl.RECORDS_READ_STATISTICS_KEY);
        stat1.setValue(300L);

        MetricEventDto.MetricStatistic stat2 = new MetricEventDto.MetricStatistic();
        stat2.setKey(MetricServiceImpl.ERROR_COUNT_STATISTICS_KEY);
        stat2.setValue(15);

        List<MetricEventDto.MetricStatistic> stats = new ArrayList<>();
        stats.add(stat1);
        stats.add(stat2);

        return stats;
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
