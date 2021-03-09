package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.exceptions.CapacityException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidStreamStateException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidWorkerStateException;
import com.teradata.streams.sitecoordinator.models.IngestWorkerConsumeAction;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamSourceConfig;
import com.teradata.streams.sitecoordinator.services.SiteManager;
import com.teradata.streams.sitecoordinator.services.WorkerManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import javax.annotation.PostConstruct;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

@Service
public class SiteManagerImpl implements SiteManager {
    Logger logger = LoggerFactory.getLogger(SiteManagerImpl.class);

    private final static int THREAD_POOL_SIZE = 10;
    private ExecutorService executorService;

    Map<String, Stream> streamByStreamIdMap;

    @Autowired
    private WorkerManager workerManager;

    @PostConstruct
    private void init() {
        executorService = Executors.newFixedThreadPool(THREAD_POOL_SIZE);
        streamByStreamIdMap = new HashMap<>();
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
        } catch (Throwable e) {
            logger.warn("registerStream() Failed (possible that the stream with same id was already registered) - streamId: {}", streamId,e);
            throw new InvalidConfigException("Failed to register stream(possible duplicate)", e);
        }

        logger.info("registerStream() - Stream Registered streamId: {}",streamId);

        // TODO Notify Control plane of STREAM Started
    }

    @Override
    public Stream getStream(String streamId) throws InvalidConfigException {
        if (!streamByStreamIdMap.containsKey(streamId)) {
            throw new InvalidConfigException("Stream not found");
        }
        return streamByStreamIdMap.get(streamId);
    }


}
