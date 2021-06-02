package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.api.common.internal.metrics.MetricEventType;
import com.teradata.streams.sitecoordinator.dto.worker.ConsumeTaskStatusDTO;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Async;
import org.springframework.scheduling.annotation.EnableAsync;
import org.springframework.stereotype.Service;

import com.teradata.streams.api.client.MetricClient;
import com.teradata.streams.api.client.exceptions.InvalidInputException;
import com.teradata.streams.api.common.internal.metrics.MetricEventDto;
import com.teradata.streams.sitecoordinator.exceptions.InvalidRequestException;
import com.teradata.streams.sitecoordinator.services.MetricService;

import java.time.Instant;

@Service
@EnableAsync
public class MetricServiceImpl implements MetricService {
    public static final String RECORDS_READ_STATISTICS_KEY = "Records_Read";
    public static final String ERROR_COUNT_STATISTICS_KEY = "Error_Count";
    public static final String DEFAULT_RESOURCE_TYPE = "STREAM";
    public static final String WORKER_ID_TAG_KEY = "worker_id";

    private static final Logger logger = LoggerFactory.getLogger(MetricServiceImpl.class);
	
    @Autowired
    private MetricClient metricClient;

    @Value("${site-coordinator.managementplane.enabled:true}")
    private boolean isManagementPlaneEnabled;

    @Async
    public void postMetric(MetricEventDto metricEvent) {

        //ignore sending to management plane if not enabled
        if(!isManagementPlaneEnabled) {
            return;
        }

        logger.debug("Received request to log metric {}. Calling control plane to post the metric", metricEvent);
        try {
            metricClient.postMetric(metricEvent);
        } catch (InvalidInputException e) {
            throw new InvalidRequestException(e.getMessage(), e);
        }
        logger.trace("Successfully sent the metric even to control plane");
    }

    public MetricEventDto generateErrorMetricEventDto(ConsumeTaskStatusDTO consumeTaskStatusDTO, String workerId) {
        MetricEventDto metricEventDto = new MetricEventDto();
        metricEventDto.setType(MetricEventType.STREAM_STATS);
        metricEventDto.setResourceId(consumeTaskStatusDTO.getStreamId());
        metricEventDto.setResourceType(DEFAULT_RESOURCE_TYPE);
        metricEventDto.setTimestamp(Instant.now().toEpochMilli());

        metricEventDto.addStatistic(generateMetricStatistic(RECORDS_READ_STATISTICS_KEY,
                consumeTaskStatusDTO.getIngestReadyCount() + consumeTaskStatusDTO.getErrorCount()));
        metricEventDto.addStatistic(generateMetricStatistic(ERROR_COUNT_STATISTICS_KEY,
                consumeTaskStatusDTO.getErrorCount()));

        MetricEventDto.MetricTag tag1 = new MetricEventDto.MetricTag();
        tag1.setKey(WORKER_ID_TAG_KEY);
        tag1.setValue(workerId);
        metricEventDto.addTag(tag1);

        return metricEventDto;
    }

    private MetricEventDto.MetricStatistic generateMetricStatistic(String key, Integer value) {
        MetricEventDto.MetricStatistic metricStatistic = new MetricEventDto.MetricStatistic();
        metricStatistic.setKey(key);
        metricStatistic.setValue(value);
        return metricStatistic;
    }
}
