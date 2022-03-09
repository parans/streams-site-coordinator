package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.constants.ErrorMessageTemplates;
import com.teradata.streams.sitecoordinator.dto.stream.StreamStatusDTO;
import com.teradata.streams.sitecoordinator.exceptions.*;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamStatus;
import com.teradata.streams.sitecoordinator.models.Worker;
import com.teradata.streams.sitecoordinator.services.DatabaseIngestScheduler;
import com.teradata.streams.sitecoordinator.services.SiteManager;
import com.teradata.streams.sitecoordinator.services.WorkerManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.text.MessageFormat;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Service
public class SiteManagerImpl implements SiteManager {
    private static final Logger logger = LoggerFactory.getLogger(SiteManagerImpl.class);

    private final Map<String, Stream> streamByStreamIdMap;

    @Autowired
    private DatabaseIngestScheduler databaseIngestScheduler;


    @Autowired
    private WorkerManager workerManager;

    public SiteManagerImpl() {
        this.streamByStreamIdMap = new ConcurrentHashMap<>();
    }

    @Override
    public void registerStream(Stream stream) {
        String streamId = stream.getId();
        logger.info("registerStream() Begin - streamId: {}", streamId);

        // Guard block - checks if the stream is already registered.
        if (streamByStreamIdMap.containsKey(streamId)) {
            String message = MessageFormat.format("Stream - {0} is already registered with SC. Start stream " +
                    "request is being processed for the stream.", streamId);

            StreamStatusDTO streamStatusDTO = new StreamStatusDTO();
            streamStatusDTO.setStreamId(stream.getId());
            streamStatusDTO.setTaskId(stream.getManagementPlaneTaskId());
            streamStatusDTO.setStatus(StreamStatusDTO.STATUS.STARTING);

            throw new DuplicateStreamActionRequestException(message,streamStatusDTO );
        }

        stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.NEW);
        // Add stream to map
        streamByStreamIdMap.put(streamId, stream);
        logger.info("registerStream() end - streamId: {} added to the map", streamId);
    }

    @Override
    public void registerIngestWorkers(Stream stream) throws InvalidConfigException {
        String streamId = stream.getId();
        try {
            workerManager.registerIngestWorkers(stream.getId());
            logger.info("Registered Ingest workers with Worker Manager - streamId: {}", streamId);
        } catch (InvalidStreamStateException e) {
            logger.error("Failed to register Ingest workers - streamId: {}, error: {}", streamId, e);
            throw new InvalidConfigException(ErrorMessageTemplates.UNKNOWN_ERROR_MESSAGE);
        }

        logger.info("registerStream() - Ingest workers registered for the streamId: {}",streamId);
    }

    @Override
    public void invalidateStreamAndWorkers(String streamId) {
        logger.info("invalidateStreamAndWorkers() Begin - streamId: {}", streamId);

        // Invalidate workers
        workerManager.unregisterIngestWorkers(streamId);
        // Invalidate stream
        streamByStreamIdMap.remove(streamId);

        logger.info("invalidateStreamAndWorkers() Completed - streamId: {}", streamId);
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


    @Override
    public void reconfigureStream(Stream stream) throws InvalidStreamStateException, InvalidConfigException {
        if(stream == null) {
            logger.error("Stream is null");
            throw new InvalidStreamStateException("Stream is null");
        }
        if(!stream.getStreamStatus().getCurrentState().compareAndSet(StreamStatus.STATE.ACTIVE, StreamStatus.STATE.RESET)) {
            logger.error("reconfigure() - Invalid stream state, streamId: {}, current state:{}, expected state {}", stream.getId(),
                    stream.getStreamStatus().getCurrentState(), StreamStatus.STATE.RESET);
            throw new InvalidStreamStateException("Stream state is invalid, expected state RESET but was " + stream.getStreamStatus().getCurrentState());
        }
        try {
            databaseIngestScheduler.block(stream.getId());
            workerManager.reconfigureWorkers(stream);
            databaseIngestScheduler.unblock(stream.getId());
        } catch(InvalidStateException exp) {
            logger.error("reconfigure() - Ingest task state is invalid, streamId:{}, error:{}", stream.getId(), exp);
            throw new InvalidStreamStateException("Ingest task state is invalid", exp);
        }

        if(!stream.getStreamStatus().getCurrentState().compareAndSet(StreamStatus.STATE.RESET, StreamStatus.STATE.ACTIVE)) {
            logger.error("reconfigure() - Invalid stream state, streamId: {}, current state:{}, expected state {}", stream.getId(),
                    stream.getStreamStatus().getCurrentState(), StreamStatus.STATE.RESET);
            throw new InvalidStreamStateException("Stream state is invalid, expected state RESET but was " + stream.getStreamStatus().getCurrentState());
        }
    }

    @Override
    public List<Worker> getWorkers(String streamId) throws InvalidStreamStateException, InvalidConfigException {
        return workerManager.getActiveWorkers(streamId);
    }

    @Override
    public void overProvisionWorkers(String streamId, int additionalWorkers) throws InvalidConfigException {
        workerManager.overProvisionWorkers(streamId, additionalWorkers);
    }
}
