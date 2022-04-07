package com.teradata.streams.sitecoordinator.services.autoscaler;

import com.teradata.streams.sitecoordinator.dto.stream.StreamingConfigDTO;
import com.teradata.streams.sitecoordinator.services.StreamManager;
import com.teradata.streams.sitecoordinator.services.impl.AbstractIngestQueryManagerImpl;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.beans.factory.annotation.Autowired;

import javax.annotation.PostConstruct;

/**
 * This is a bridge between Anutoscaler and web.app
 * Once Autoscaler is a separate (out-of-proc) component, it will interact with SiteCoordinator
 * through a REST call (as of today).
 * To simulate this behavior (and being in-proc), we need to access an instance of StreamManager.
 * This is what this Bridge is for.
 */
@Service
public class Bridge {
    private static final Logger logger = LoggerFactory.getLogger(Bridge.class);

    @Autowired
    private StreamManager streamManager;

    private static Bridge bridge;

    @PostConstruct
    protected void init() {
        logger.trace("Bridge post constructor");
        bridge = this;
    }

    /**
     * Delegation of the configure-stream call (using previously saved instance of StreamManager
     * @param streamingConfigDTO
     */
    public static void configureStreams(StreamingConfigDTO streamingConfigDTO) {
        if (bridge != null && bridge.streamManager != null) {
            bridge.streamManager.configureStreams(streamingConfigDTO);
        } else {
            logger.error("Bridge: is not initialized properly");
        }
    }
}
