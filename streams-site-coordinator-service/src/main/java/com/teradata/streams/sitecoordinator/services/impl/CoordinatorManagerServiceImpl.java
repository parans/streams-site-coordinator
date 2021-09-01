package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.api.common.external.streams.StreamStatus;
import com.teradata.streams.api.common.internal.metrics.MetricEventDto;
import com.teradata.streams.api.common.internal.metrics.MetricEventType;
import com.teradata.streams.api.common.internal.streams.PostStreamStatusDto;
import com.teradata.streams.sitecoordinator.dto.stream.PartitionOffsetsDTO;
import com.teradata.streams.sitecoordinator.exceptions.CoordinatorManagerException;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.services.CoordinatorManagerService;
import com.teradata.streams.sitecoordinator.util.HttpUtil;
import com.teradata.streams.sitecoordinator.util.JsonUtil;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;

import java.io.IOException;
import java.net.URISyntaxException;
import java.util.List;
import java.util.stream.Collectors;

/**
 * This class manages interactions with the Management plane
 * @author sp186129
 *
 */
public class CoordinatorManagerServiceImpl implements CoordinatorManagerService {
    private static Logger logger = LoggerFactory.getLogger(CoordinatorManagerServiceImpl.class);

    @Value("${site-coordinator.managementplane.url:http://ecsloadbalancer-940247153.us-west-2.elb.amazonaws.com/}")
    private String managementPlaneBaseUrl;

    @Value("${site-coordinator.managementplane.url.state:internal/api/v1/streams/}")
    private String stateUrl;

    @Value("${site-coordinator.managementplane.url.metrics:internal/api/v1/metrics}")
    private String metricsUrl;

    @Value("${site-coordinator.managementplane.url.bootstrap:internal/api/v1/%s/init}")
    private String bootstrapUrl;

    @Value("${site-coordinator.site.id:UnknownSiteId}")
    private String siteId;

    @Autowired
    HttpUtil httpUtil;

    @Autowired
    private MeterRegistry meterRegistry;
    
    private static final String MAX_LATENCY_KEY = "max_latency_ms";
    private static final String AVERAGE_LATENCY_KEY = "avg_latency_ms";

    @Override
    public void reportStreamStatus(Stream stream) throws CoordinatorManagerException {
        PostStreamStatusDto postStreamStatusDto = new PostStreamStatusDto();
        StreamStatus streamStatus = stream.getStreamStatus().getCurrentState().get().externalStatus();
        try {
            postStreamStatusDto.setStatus(streamStatus);
        } catch (IllegalArgumentException ex) {
            String errorMessage = "Invalid Stream status " + stream.getId();
            throw new CoordinatorManagerException(errorMessage, ex);
        }

        if (stream.getStreamStatus().getCurrentState().toString().equals(StreamStatus.ERROR.name())) {
            // TODO: Populate error type.
            postStreamStatusDto.setMessage(stream.getStreamStatus().getReason());
        }

        try {
            String requestBody = JsonUtil.serializeAsString(postStreamStatusDto);
            String url = managementPlaneBaseUrl.concat(stateUrl).concat(stream.getId());
            httpUtil.updateState(requestBody, url);
            logger.debug("Status updated for stream - {}, {}", stream.getId(), streamStatus);
        } catch (URISyntaxException | InterruptedException | IOException e) {
            logger.error("Status not reported for streamId {} due to {} ", stream.getId(), e.getMessage());
            //This is to satisfy sonar, doing as recommended
            Thread.currentThread().interrupt();
            throw new CoordinatorManagerException(e.getMessage(), e);
        }
    }

    @Override
    public void reportStreamOffsets(Stream stream) throws CoordinatorManagerException {
        MetricEventDto metricEventDto = new MetricEventDto();
        metricEventDto.setResourceId(stream.getId());
        metricEventDto.setTimestamp(System.currentTimeMillis());
        metricEventDto.setResourceType("Stream");
        metricEventDto.setSiteId(siteId);
        metricEventDto.setType(MetricEventType.STREAM_OFFSETS);

        addMetricStatistics(stream, metricEventDto);

        String message;
        try {
            message = JsonUtil.serializeAsString(metricEventDto);
            logger.debug("Stats reported:{}", message);
            String url = managementPlaneBaseUrl.concat(metricsUrl);
            httpUtil.postMessage(message, url);
        } catch (URISyntaxException | IOException | InterruptedException e) {
            logger.error("Status not reported for streamId {} due to {}", stream.getId(), e.getMessage());
            //This is to satisfy sonar, doing as recommended
            Thread.currentThread().interrupt();
            throw new CoordinatorManagerException(e.getMessage(), e);
        }
    }
    
    private void addMetricStatistics(Stream stream, MetricEventDto metricEventDto) {
        MetricEventDto.MetricStatistic metricStatistic = new MetricEventDto.MetricStatistic();
        metricStatistic.setKey("offsets");
        List<PartitionOffsetsDTO> partitionOffsets = stream
                .getStreamStatus()
                .getCurrentIngestedOffsets()
                .entrySet()
                .stream()
                .map(entry -> {
                    PartitionOffsetsDTO offsetsDTO = new PartitionOffsetsDTO();
                    offsetsDTO.setPartition(Integer.parseInt( entry.getKey()));
                    offsetsDTO.setStartOffset(Long.parseLong(entry.getValue()));
                    return offsetsDTO;
                })
                .collect(Collectors.toList());
        metricStatistic.setValue(partitionOffsets);
        metricEventDto.addStatistic(metricStatistic);
        
        MetricEventDto.MetricStatistic maxLatency = new MetricEventDto.MetricStatistic();
        maxLatency.setKey(MAX_LATENCY_KEY);
        maxLatency.setValue(stream.getStreamStatus().getMaxLatencyMs());
        metricEventDto.addStatistic(maxLatency);

        MetricEventDto.MetricStatistic averageLatency = new MetricEventDto.MetricStatistic();
        averageLatency.setKey(AVERAGE_LATENCY_KEY);
        averageLatency.setValue(stream.getStreamStatus().getAverageLatencyMs());
        metricEventDto.addStatistic(averageLatency);
    }

    @Override
    public void bootstrapRequest() throws CoordinatorManagerException {

        try {
            // the bootstrap does not have anything in body
            String requestBody = "{}";
            String siteURLSuffix = "sites/"+ siteId;
            String url = managementPlaneBaseUrl + String.format(bootstrapUrl, siteURLSuffix);

            httpUtil.postMessage(requestBody, url);

            logger.info("Sent Bootstrap request to management plane");

        } catch (URISyntaxException | IOException | InterruptedException e) {
            logger.error("BootStrap is not sent during startup: {}", e.getMessage());

            //This is to satisfy sonar, doing as recommended
            Thread.currentThread().interrupt();

            throw new CoordinatorManagerException(e.getMessage(), e);
        }

    }

}
