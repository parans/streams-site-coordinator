package com.teradata.streams.sitecoordinator.services;

import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.models.Stream;

/**
 * Responsible for starting /Stopping stream
 * @author  av250051
 */
public interface StreamManager {
    /**
     * Idempotent call to provision stream resources and schedule stream actions
     * @param startStreamRequestDTO Start Stream Config
     */
    void startStream( StartStreamRequestDTO startStreamRequestDTO) throws InvalidConfigException;

    /**
     * Idempotent call to stop stream operations and de-provision stream resources
     * @param streamId Unique stream Id
     */
    void stopStream(String streamId) throws InvalidConfigException;
}
