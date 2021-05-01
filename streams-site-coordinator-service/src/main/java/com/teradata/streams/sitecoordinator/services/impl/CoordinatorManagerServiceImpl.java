package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.api.common.external.streams.StreamStatus;
import com.teradata.streams.api.common.internal.streams.PostStreamStatusDto;
import com.teradata.streams.sitecoordinator.exceptions.CoordinatorManagerException;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.services.CoordinatorManagerService;
import com.teradata.streams.sitecoordinator.util.HttpUtil;
import com.teradata.streams.sitecoordinator.util.JsonUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;

import java.io.IOException;
import java.net.URISyntaxException;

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

    @Autowired
    HttpUtil httpUtil;

    @Override
    public void reportStreamStatus(Stream stream) throws CoordinatorManagerException {
        PostStreamStatusDto postStreamStatusDto = new PostStreamStatusDto();

        try {
            StreamStatus streamStatus = StreamStatus.valueOf(stream.getStreamStatus().getCurrentState().toString());
            postStreamStatusDto.setStatus(streamStatus);
        } catch (IllegalArgumentException ex) {
            String errorMessage = "Invalid Stream status";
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

            logger.debug("Status updated for stream - {}", stream.getId());
        } catch (URISyntaxException | IOException | InterruptedException e) {
            logger.error("Status not reported: {}", e);
            //This is to satisfy sonar, doing as recommended
            Thread.currentThread().interrupt();
            throw new CoordinatorManagerException(e.getMessage(), e);
        }
    }

}
