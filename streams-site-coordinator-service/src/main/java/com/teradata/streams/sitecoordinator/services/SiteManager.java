package com.teradata.streams.sitecoordinator.services;

import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidStreamStateException;
import com.teradata.streams.sitecoordinator.exceptions.ResourceNotFoundException;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.Worker;

import java.util.Collection;
import java.util.List;

/**
 * Provides interface for APIs to interact with Streams
 * Manages the health of Streams
 * @author  av250051
 */
public interface SiteManager {

    /**
     * Registers a stream with the site manager.
     *
     * @param stream  New Stream
     */
    void registerStream(Stream stream);

    /**
     * Registers Ingest workers with Worker manager for the stream.
     *
     * @param stream  New Stream
     * @throws InvalidConfigException if Stream is not Found or if the workers are already registered with the worker
     * manager.
     */
    void registerIngestWorkers(Stream stream) throws InvalidConfigException ;

    /**
     * Unregisters the stream from the Site Manager
     * Unregister Ingest workers from Worker manager;
     *
     * @param streamId Unique Stream Id
     */
    void invalidateStreamAndWorkers(String streamId);

    /**
     *
     * @param streamId Unique Stream Id
     * @return Instance of Stream wit stream Id
     * @throws ResourceNotFoundException if the stream does not exist
     */
    Stream getStream(String streamId) throws ResourceNotFoundException;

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

    /**
     * Return list of workers associated with givenstream
     * @param streamId
     * @throws InvalidStreamStateException
     * @throws InvalidConfigException
     */
    List<Worker> getWorkers(String streamId) throws InvalidStreamStateException, InvalidConfigException;

    /**
     * Method allocated necessary space to accommodate additional workers
     * @param streamId
     * @param additionalWorkers
     * @throws InvalidConfigException
     */
    List<String> provisionWorkers(String streamId, int additionalWorkers) throws InvalidConfigException, InvalidStreamStateException;

    /**
     * Method blocks all ingestion operations (to allow re-configuration)
     * @param streamId
     */
    void blockIngestion(String streamId);

    /**
     * Method unblocks all previously blocked ingestion operations
     * @param streamId
     */
    void unblockIngestion(String streamId);
}
