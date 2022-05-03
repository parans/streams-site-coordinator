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
     * Moves a task from READY -> BLOCKED
     * or from WAITING -> BLOCKED
     * all other transitions are invalid and throws an InvalidStateException
     * @param streamId
     */
    void block(String streamId);

    /**
     * Same as 'block' method above but with wait/retries
     * @param streamId
     */
    void waitForBlock(String streamId);

    /**
     * Moves a task from BLOCKED -> WAITING
     * The only valid transitions for a BLOCKED task is WAITING/TERMINATE
     * @param streamId
     */
    void unblock(String streamId);

    /**
     * Starts the Scheduler
     */
    void startUp();

    /**
     * Stops the Scheduler
     */
    void shutDown();
}
