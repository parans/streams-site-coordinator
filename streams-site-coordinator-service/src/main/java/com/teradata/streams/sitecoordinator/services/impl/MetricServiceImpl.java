package com.teradata.streams.sitecoordinator.services.impl;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import com.teradata.streams.api.client.MetricClient;
import com.teradata.streams.api.client.exceptions.InvalidInputException;
import com.teradata.streams.api.common.internal.metrics.MetricEventDto;
import com.teradata.streams.sitecoordinator.exceptions.InvalidRequestException;
import com.teradata.streams.sitecoordinator.services.MetricService;

@Service
public class MetricServiceImpl implements MetricService {
	private static Logger logger = LoggerFactory.getLogger(MetricServiceImpl.class);
	
    @Autowired
    private MetricClient metricClient;

    public void postMetric(MetricEventDto metricEvent) {
        logger.debug("Received request to log metric {}. Calling control plane to post the metric", metricEvent);
        try {
            metricClient.postMetric(metricEvent);
        } catch (InvalidInputException e) {
            throw new InvalidRequestException(e.getMessage(), e);
        }
        logger.trace("Successfully sent the metric even to control plane");
    }
}
