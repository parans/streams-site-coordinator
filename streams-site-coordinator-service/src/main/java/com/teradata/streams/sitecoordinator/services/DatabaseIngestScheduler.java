package com.teradata.streams.sitecoordinator.services;

import com.teradata.streams.sitecoordinator.exceptions.IngestSchedulerException;
import com.teradata.streams.sitecoordinator.services.scheduler.IngestTask;

/**
 * Responsible for scheduling ingest tasks
 */
public interface DatabaseIngestScheduler {

    /**
     * Submit an IngestTask to the scheduler
     * 
     * @param ingestTask
     * @throws IngestSchedulerException
     */
    void submit(IngestTask ingestTask) throws IngestSchedulerException;

    /**
     * Signal the ingest task as READY
     * 
     * @param streamId
     */
    void signalReady(String streamId);

    /**
     * Signal the ingest task to TERMINATE
     * 
     * @param streamId
     */
    void signalTerminate(String streamId);

    /**
     * Starts the Scheduler
     */
    void startUp();

    /**
     * Stops the Scheduler
     */
    void shutDown();
}
