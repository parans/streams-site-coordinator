package com.teradata.streams.sitecoordinator.services.impl;

import java.io.IOException;
import java.net.URISyntaxException;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Supplier;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;

import com.teradata.streams.sitecoordinator.exceptions.CoordinatorManagerException;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamStatus;
import com.teradata.streams.sitecoordinator.services.CoordinatorManagerService;
import com.teradata.streams.sitecoordinator.util.HttpUtil;
import com.teradata.streams.sitecoordinator.util.JsonUtil;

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

    private Supplier<Map<String, String>> updateStreamStateBody = () -> {
        Map<String, String> map = new HashMap<>();
        map.put("status", "string");
        map.put("error", "string");
        map.put("message", "string");
        return map;
    };

    @Autowired
    HttpUtil httpUtil;

    @Override
    public void reportStreamStatus(Stream stream) throws CoordinatorManagerException {
        updateStreamStateBody.get().put("status", stream.getStreamStatus().getCurrentState().toString());
        if(stream.getStreamStatus().getCurrentState().get().equals(StreamStatus.STATE.ERROR)) {
            updateStreamStateBody.get().put("error", stream.getStreamStatus().getReason());
            updateStreamStateBody.get().remove("message", stream.getStreamStatus().getReason());
        } else {
            updateStreamStateBody.get().remove("error");
            updateStreamStateBody.get().remove("message");
        }
        String message;
        try {
            message = JsonUtil.serializeAsString(updateStreamStateBody);
            String url = managementPlaneBaseUrl.concat(stateUrl).concat(stream.getId());
            httpUtil.updateState(message, url);
        } catch (URISyntaxException | IOException | InterruptedException e) {
            logger.error("Status not reported:{}", e);
            //This is to satisfy sonar, doing as recommended
            Thread.currentThread().interrupt();
            throw new CoordinatorManagerException(e.getMessage(), e);
        }
    }

}
