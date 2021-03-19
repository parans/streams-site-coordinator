package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.api.client.MetricClient;
import com.teradata.streams.api.client.exceptions.InvalidInputException;
import com.teradata.streams.api.common.internal.metrics.MetricEventDto;
import com.teradata.streams.api.common.internal.metrics.MetricEventType;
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

    private MetricEventDto getDummyMetricEventDto() {
        MetricEventDto metricEvent = new MetricEventDto();

        metricEvent.setResourceId("abcde-1234");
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
}
