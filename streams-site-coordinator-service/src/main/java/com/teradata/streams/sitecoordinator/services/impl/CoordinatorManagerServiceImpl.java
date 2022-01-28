package com.teradata.streams.sitecoordinator.services.impl;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.teradata.streams.api.common.external.streams.StreamStatus;
import com.teradata.streams.api.common.external.streams.actions.parameters.InitActionParametersDto;
import com.teradata.streams.api.common.internal.metrics.MetricEventDto;
import com.teradata.streams.api.common.internal.metrics.MetricEventType;
import com.teradata.streams.api.common.internal.sites.SiteActionType;
import com.teradata.streams.api.common.internal.sites.SiteActionsDto;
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
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Value("${site-coordinator.managementplane.url:http://ecsloadbalancer-940247153.us-west-2.elb.amazonaws.com/}")
    private String managementPlaneBaseUrl;

    @Value("${site-coordinator.managementplane.url.state:internal/api/v1/streams/}")
    private String stateUrl;

    @Value("${site-coordinator.managementplane.url.metrics:internal/api/v1/metrics}")
    private String metricsUrl;

    @Value("${site-coordinator.managementplane.url.bootstrap:internal/api/v1/%s/actions}")
    private String bootstrapUrl;

    @Value("${site-coordinator.site.id:UnknownSiteId}")
    private String siteId;

    @Autowired
    HttpUtil httpUtil;

    @Autowired
    private MeterRegistry meterRegistry;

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

        MetricEventDto.MetricStatistic metricStatistic = new MetricEventDto.MetricStatistic();
        metricStatistic.setKey("offsets");
        List<PartitionOffsetsDTO> partitionOffsets = stream
                .getStreamStatus()
                .getLastCommitedOffsets()
                .entrySet()
                .stream()
                .map(entry -> {
                    PartitionOffsetsDTO offsetsDTO = new PartitionOffsetsDTO();
                    offsetsDTO.setPartition(entry.getKey());
                    offsetsDTO.setStartOffset(entry.getValue());
                    return offsetsDTO;
                })
                .collect(Collectors.toList());
        metricStatistic.setValue(partitionOffsets);
        metricEventDto.addStatistic(metricStatistic);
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

    @Override
    public void bootstrapRequest(String privateIpAddress) throws CoordinatorManagerException {

        try {
            InitActionParametersDto initActionParametersDto = new InitActionParametersDto();
            initActionParametersDto.setSiteCoordinatorIp(privateIpAddress);

            SiteActionsDto siteActionsDto = new SiteActionsDto();
            siteActionsDto.setAction(SiteActionType.INIT);
            siteActionsDto.setParameters(initActionParametersDto);

            String requestBody = objectMapper.writeValueAsString(siteActionsDto);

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
