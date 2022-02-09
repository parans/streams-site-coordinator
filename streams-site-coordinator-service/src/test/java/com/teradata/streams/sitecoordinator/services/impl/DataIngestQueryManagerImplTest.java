package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.api.common.internal.metrics.MetricEventDto;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamStatus;
import com.teradata.streams.sitecoordinator.services.MetricService;
import com.teradata.streams.sitecoordinator.services.StreamMonitor;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.test.util.ReflectionTestUtils;

import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class DataIngestQueryManagerImplTest {
    
    @Mock
    MetricService metricService;
    
    @Mock
    StreamMonitor streamMonitor;
    
    @InjectMocks
    DataIngestQueryManagerImpl queryManager;
    
    @BeforeEach
    public void setup() {
        ReflectionTestUtils.setField(queryManager, "metricService", metricService);
        ReflectionTestUtils.setField(queryManager, "streamMonitor", streamMonitor);
    }
    
    @Test
    void testPostIngestMetricsSendsStats() {
        String streamId = "streamId";
        
        Stream mockStream = mock(Stream.class);
        StreamStatus mockStreamStatus = mock(StreamStatus.class);
        
        when(mockStream.getId())
                .thenReturn(streamId);
        when(mockStream.getStreamStatus())
                .thenReturn(mockStreamStatus);
        when(mockStreamStatus.getAverageLatencyMs())
                .thenReturn(Long.valueOf(5000));
        when(mockStreamStatus.getMaxLatencyMs())
                .thenReturn(Long.valueOf(10000));
        when(mockStreamStatus.getThroughput())
                .thenReturn(Double.valueOf(9999));
        
        when(metricService.generateMetricStatistic(MetricServiceImpl.INGESTED_COUNT_STATISTICS_KEY, 100))
                .thenReturn(new MetricEventDto.MetricStatistic());
        when(metricService.generateMetricEventDto(eq(streamId), any(), any()))
                .thenReturn(new MetricEventDto());
        
        queryManager.postIngestMetrics(mockStream, 100);
        verify(metricService).postMetric(any());
        
        when(metricService.generateMetricStatistic(MetricServiceImpl.INGESTED_COUNT_STATISTICS_KEY, 200))
                .thenReturn(new MetricEventDto.MetricStatistic());
        
        queryManager.postIngestMetrics(mockStream, 200);
        verify(metricService, times(2)).postMetric(any());
    }

}
