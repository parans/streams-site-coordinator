package com.teradata.streams.sitecoordinator.services;

import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidStreamStateException;
import com.teradata.streams.sitecoordinator.models.Stream;

import java.util.Collection;

/**
 * Provides interface for APIs to interact with Streams
 * Manages the health of Streams
 * @author  av250051
 */
public interface SiteManager {

    /**
     *
     * Registers a Stream and creates site coordinator resources needed for it.
     *
     * @param stream  New Stream
     * @throws InvalidConfigException if stream configuration is not correct
     *
     */
    void registerStream(Stream stream) throws InvalidConfigException;

    /**
     *
     * Invalidates and cleans up stream resources on site coordinator
     * NOTE - This operation does not stop the container processes
     * @param streamId Unique Stream Id
     * @throws InvalidConfigException if Stream is not Found
     *
     */
    void unregisterStream(String streamId) throws InvalidConfigException, InvalidStreamStateException;

    /**
     *
     * @param streamId Unique Stream Id
     * @return Instance of Stream wit stream Id
     * @throws InvalidConfigException if Stream is not Found
     */
    Stream getStream(String streamId) throws  InvalidConfigException;

    Collection<Stream> getStreams();

    /**
     * Check if a stream with the same id exists
     * @param streamId
     * @return
     */
    boolean isStreamExists(String streamId);

    /**
     * Reconfigure this stream
     * @param stream
     * @throws InvalidStreamStateException
     * @throws InvalidConfigException
     */
    void reconfigureStream(Stream stream) throws InvalidStreamStateException, InvalidConfigException;

}
