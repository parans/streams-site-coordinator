package com.teradata.streams.sitecoordinator.services.scheduler;

import java.sql.Connection;
import java.util.function.Consumer;

import com.teradata.streams.sitecoordinator.exceptions.InvalidStateException;
import com.teradata.streams.sitecoordinator.models.Stream;

/**
 * IngestTask is available for a the life cycle of a stream, One-to-One mapping
 * between stream and IngestTask, An interface defining a IngestTask. IngestTask
 * defines a schedulable unit of work
 * 
 * @author sp186129
 *
 */
public interface IngestTask {

    public enum IngestTaskStatus {
        WAITING, READY, RUNNING, TERMINATE
    }

    /**
     * Tasks can go to ready when running. Track the ready status by incrementing a
     * count
     * 
     * @return
     */
    int incrementReadySignalCount();

    /**
     * Reset the ready signal count
     */
    void resetReadySignalCount();

    /**
     * Get ready signal count. This tracks how many ready signals have been received
     * while the task was {@link IngestTaskStatus.RUNNING}
     * 
     * @return
     */
    int readySignalCount();

    /**
     * Flip a bit to set terminate flag, while task is running
     */
    void terminate();

    /**
     * Check if task is terminated
     * 
     * @return
     */
    boolean isTerminated();

    /**
     * Get the {@link IngestTaskStatus}
     * 
     * @return
     */
    IngestTaskStatus getIngestTaskStatus();

    /**
     * Set the status to {@link IngestTaskStatus}
     * 
     * @param taskStatus
     * @return
     */
    boolean setTaskStatus(IngestTaskStatus taskStatus);

    /**
     * Get the {@link Stream} definition
     * 
     * @return
     */
    Stream getStream();

    /**
     * Get the scheduling criteria of this StreamTask. The scheduling criteria could
     * either be deadline or weight based on the type of the ingest task
     * 
     * @return
     */
    long schedulingCriteria();

    /**
     * This method will be called by the {@link DatabaseIngestSchedulerImpl} to
     * adjust the scheduling criteria after the task finishes one run. This is
     * getting the task adjusted for its next run. For a Deadline based ingest task
     * the implementation of this method will be extending the deadline.
     */
    void adjustSchedulingCriteria();

    /**
     * Process the ready signals received when a task was running
     * {@link IngestTaskStatus.RUNNING}
     */
    public void processPendingReadySignals(Consumer<IngestTask> consumer);

    /**
     * Predicate to check if task is runnable
     */
    boolean isRunnable();

    /**
     * The work that needs to be performed as part of this IngestTask.
     * 
     * @param connection
     */
    void execute(Connection connection);
}