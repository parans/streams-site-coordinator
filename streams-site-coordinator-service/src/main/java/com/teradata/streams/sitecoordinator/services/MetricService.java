package com.teradata.streams.sitecoordinator.services;

import com.teradata.streams.api.common.internal.metrics.MetricEventDto;
import com.teradata.streams.sitecoordinator.dto.worker.ConsumeTaskStatusDTO;

public interface MetricService {
    void postMetric(MetricEventDto metricEventDto);

    MetricEventDto generateErrorMetricEventDto(ConsumeTaskStatusDTO consumeTaskStatusDTO, String workerId);
}
