package com.teradata.streams.sitecoordinator.services;

import com.teradata.streams.api.common.internal.metrics.MetricEventDto;

public interface MetricService {
    void postMetric(MetricEventDto metricEventDto);

    MetricEventDto generateMetricEventDto(String streamId, String workerId,
                                          MetricEventDto.MetricStatistic statistic);

    MetricEventDto.MetricStatistic generateMetricStatistic(String key, Integer value);
}
