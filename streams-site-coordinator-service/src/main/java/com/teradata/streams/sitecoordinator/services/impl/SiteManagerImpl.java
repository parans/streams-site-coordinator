package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidStreamStateException;
import com.teradata.streams.sitecoordinator.exceptions.ResourceNotFoundException;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamStatus;
import com.teradata.streams.sitecoordinator.services.DatabaseIngestScheduler;
import com.teradata.streams.sitecoordinator.services.SiteManager;
import com.teradata.streams.sitecoordinator.services.WorkerManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ScheduledExecutorService;

@Service
public class SiteManagerImpl implements SiteManager {
    private static final Logger logger = LoggerFactory.getLogger(SiteManagerImpl.class);

    private Map<String, Stream> streamByStreamIdMap;

    @Autowired
    private DatabaseIngestScheduler databaseIngestScheduler;

    @Autowired
    private ScheduledExecutorService scheduledExecutorService;

    @Autowired
    private WorkerManager workerManager;

    public SiteManagerImpl() {
        this.streamByStreamIdMap = new HashMap<>();
    }

    @Override
    public void registerStream(Stream stream) throws InvalidConfigException {
        String streamId = stream.getId();
        logger.info("registerStream() Begin - streamId: {}", streamId);
        // Add stream to map
        streamByStreamIdMap.put(streamId, stream);
        try {
            workerManager.registerIngestWorkers(stream.getId());
            logger.info("Registered Workers with Worker Manager - streamId: {}", streamId);
        } catch (InvalidStreamStateException e) {
            logger.error("Failed to register Stream - streamId: {}, error: {}", streamId, e);
            throw new InvalidConfigException("Failed to register Stream", e);
        }

        logger.info("registerStream() - Stream Registered streamId: {}",streamId);

        // TODO Notify Control plane of STREAM Started
    }

    @Override
    public void unregisterStream(String streamId) throws InvalidConfigException, InvalidStreamStateException {
        logger.info("invalidateStream() Begin - streamId: {}", streamId);
        // Validate stream exists
        Stream stream= getStream(streamId);
        if(stream.getStreamStatus().getCurrentState().get() == StreamStatus.STATE.STOPPED){
            logger.warn("invalidateStream() - stream is in STOPPED state, streamId: {}", streamId);
            throw new InvalidConfigException("Stream is already in STOPPED state");
        }
        // Invalidate workers
        workerManager.unregisterIngestWorkers(streamId);
        // Remove stream
        streamByStreamIdMap.remove(streamId);
        logger.info("invalidateStream() Completed - streamId: {}", streamId);
        // TODO Notify Control plane of STREAM invalidated

    }

    @Override
    public Stream getStream(String streamId) throws InvalidConfigException {
        if (!streamByStreamIdMap.containsKey(streamId)) {
            throw new ResourceNotFoundException("Stream not found, streamId: " + streamId);
        }
        return streamByStreamIdMap.get(streamId);
    }

    @Override
    public Collection<Stream> getStreams() {
        return streamByStreamIdMap.values();
    }

    @Override
    public boolean isStreamExists(String streamId) {
        boolean streamExists = true;
        try {
            getStream(streamId);
        } catch (ResourceNotFoundException | InvalidConfigException e) {
            streamExists = false;
        }
        return streamExists;
    }
}
