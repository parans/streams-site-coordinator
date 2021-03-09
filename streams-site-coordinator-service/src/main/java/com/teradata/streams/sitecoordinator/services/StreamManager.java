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
     * Validate The external resources needed to enable the Stream. This includes , Kafka /Kinesis topics ,
     * database tables , connection configuration , security configuration etc ...
     * @param stream Stream
     * @throws InvalidConfigException when config is invalid
     */
    void validateConfiguration(Stream stream) throws InvalidConfigException;

    /**
     * Idempotent call to provision stream resources and schedule stream actions
     * @param stream Stream
     */
    void startStream(Stream stream) ;

    /**
     * Idempotent call to stop stream operations and de-provision stream resources
     * @param stream Stream
     */
    void stopStream(Stream stream) ;
}
