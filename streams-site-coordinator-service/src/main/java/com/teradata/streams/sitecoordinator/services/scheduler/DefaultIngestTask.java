package com.teradata.streams.sitecoordinator.services.scheduler;

import java.sql.Connection;
import java.util.function.Consumer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.teradata.streams.sitecoordinator.exceptions.InvalidStateException;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.services.DataIngestQueryManager;

/**
 * Implementation of IngestTask. This implementation is a period based
 * IngestTask
 * 
 * @author sp186129
 *
 */
public class DefaultIngestTask extends AbstractIngestTask {
    private static Logger logger = LoggerFactory.getLogger(DefaultIngestTask.class);
    
    private static long DEFAULT_INGEST_INTERVAL_MS = 10000L;
    private long periodInMs;
    private long deadline;
   
    private DataIngestQueryManager dataIngestQueryManager;
    
    private void init(DataIngestQueryManager dataIngestQueryManager, long periodInMs) {
        this.periodInMs = periodInMs;
        this.deadline = periodInMs + System.currentTimeMillis();
        this.dataIngestQueryManager = dataIngestQueryManager;
    }
    
    public DefaultIngestTask(DataIngestQueryManager dataIngestQueryManager, Stream stream) {
        super(stream);
        init(dataIngestQueryManager, DEFAULT_INGEST_INTERVAL_MS);
    }

    public DefaultIngestTask(DataIngestQueryManager dataIngestQueryManager, Stream stream, long periodInMs) {
        super(stream);
        if (periodInMs < 0)
            throw new IllegalArgumentException("Invalid scheduling interval");
        init(dataIngestQueryManager, periodInMs);
    }

    @Override
    public long schedulingCriteria() {
        return deadline;
    }

    @Override
    public void adjustSchedulingCriteria() {
        this.deadline = System.currentTimeMillis() + periodInMs;
    }

    @Override
    public boolean isRunnable() {
        return this.getIngestTaskStatus() == IngestTask.IngestTaskStatus.READY
                && System.currentTimeMillis() >= deadline;
    }

    @Override
    public void processPendingReadySignals(Consumer<IngestTask> consumer) {
        if (readySignalCount() == 0) {
            return;
        }
        // reset the ready signal counter
        this.resetReadySignalCount();

        boolean updated = false;
        try {
            // When another thread has set it to terminate then an exception is thrown
            // updated will be false if some other thread has set it to READY
            updated = this.setTaskStatus(IngestTaskStatus.READY);
        } catch (InvalidStateException e) {
            logger.warn("Cannot set task status: {}", e);
            return;
        }
        if (updated) {
            consumer.accept(this);
        }
    }
    
    @Override
    public void execute(Connection connection) {
        long startTime = System.currentTimeMillis();
        logger.info("execute() - INSERT SELECT *");
        try {
            dataIngestQueryManager.executeIngestQuery(this.getStream(), connection);
        } catch (Throwable e) {
            logger.error("Failed to execute ingest for stream , streamId: {}", this.getStream().getId(), e);
            // @TODO Report Metrics
        }
        long endTime = System.currentTimeMillis();
        logger.info("execute() - time(ms):{}", endTime - startTime);
    }
}
