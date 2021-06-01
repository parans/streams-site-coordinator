package com.teradata.streams.sitecoordinator.services.impl;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Supplier;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import com.teradata.streams.sitecoordinator.exceptions.CoordinatorManagerException;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.services.CoordinatorManagerService;
import com.teradata.streams.sitecoordinator.util.JsonUtil;

/**
 * This class implements No-op methods. This class is initialized in dev/local setup 
 * @author sp186129
 *
 */
public class NoopCoordinatorManagerService implements CoordinatorManagerService {
    
    private static Logger logger = LoggerFactory.getLogger(NoopCoordinatorManagerService.class);
   
    private Supplier<Map<String, String>> updateStreamStateBody = () -> {
        Map<String, String> map = new HashMap<>();
        map.put("status", "string");
        map.put("error", "string");
        map.put("message", "string");
        return map;
    };
    
    @Override
    public void reportStreamStatus(Stream stream) throws CoordinatorManagerException {
        updateStreamStateBody.get().put("status", stream.getStreamStatus().getCurrentState().toString());
        String message;
        try {
            message = JsonUtil.serializeAsString(updateStreamStateBody);
            logger.warn("Proxy implementation, reporting to control plane is off, paylod:{}", message);
        } catch (IOException  e) {
            logger.error("Status not reported:{}", e);
        }
    }

    @Override
    public void reportStreamOffsets(Stream stream) throws CoordinatorManagerException {
        try {
            String message = JsonUtil.serializeAsString(stream.getStreamStatus().getCurrentIngestedOffsets());
            logger.warn("Proxy implementation, reporting to control plane is off, paylod:{}", message);
        } catch (IOException  e) {
            logger.error("Status not reported:{}", e);
        }
    }

    @Override
    public void bootstrapRequest() throws CoordinatorManagerException {
        logger.info("Not sending the request as its NO Op");
    }
}