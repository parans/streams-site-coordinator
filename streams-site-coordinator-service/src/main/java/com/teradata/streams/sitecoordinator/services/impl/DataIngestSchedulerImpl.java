package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamSchedule;
import com.teradata.streams.sitecoordinator.models.StreamStatus;
import com.teradata.streams.sitecoordinator.services.DataIngestQueryManager;
import com.teradata.streams.sitecoordinator.services.DataIngestScheduler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import javax.annotation.PostConstruct;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

@Service
public class DataIngestSchedulerImpl implements DataIngestScheduler {
    private static final Logger logger = LoggerFactory.getLogger(DataIngestSchedulerImpl.class);

    private static final int DEFAULT_POOL_SIZE = 5;
    private ScheduledExecutorService scheduledExecutorService;

    @Autowired
    private DataIngestQueryManager dataIngestQueryManager;

    @PostConstruct
    private void init() {
        scheduledExecutorService = Executors.newScheduledThreadPool(DEFAULT_POOL_SIZE);

    }

    @Override
    public void submit(final Stream stream, StreamSchedule streamSchedule) {
        final AtomicReference<ScheduledFuture> futureRef = new AtomicReference<>();
        Runnable runnable = () -> {
            if (stream.getStreamStatus().getCurrentState().get() == StreamStatus.STATE.STOPPED) {
                // Cancel this task if stream is stopped
                if (futureRef.get() != null) {
                    futureRef.get().cancel(false);
                    logger.warn("Stopping the ingest Scheduled for Stream - streamId: {}", stream.getId());
                }
            }
            try {
                dataIngestQueryManager.executeIngestQuery(stream);
            } catch (Throwable e) {
                logger.warn("Failed to execute ingest for stream , streamId: {}", stream.getId(), e);
                // @TODO Report Metrics
            }
        };
        // @TODO - Scheduling at fixed interval . stop gap logic
        ScheduledFuture future = scheduledExecutorService.scheduleAtFixedRate(runnable,
                streamSchedule.getIngestFrequency().toMillis(),
                streamSchedule.getIngestFrequency().toMillis(),
                TimeUnit.MILLISECONDS);
        futureRef.set(future);
        logger.warn("Registered the ingest Scheduled for Stream - streamId: {}", stream.getId());

    }
}
